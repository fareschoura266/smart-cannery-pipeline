import pandas as pd
import numpy as np
import os
import gc
import warnings
warnings.filterwarnings('ignore')
from sklearn.model_selection import StratifiedKFold
from sklearn.metrics import roc_auc_score
from sklearn.preprocessing import LabelEncoder
import lightgbm as lgb
import xgboost as xgb
from catboost import CatBoostClassifier
import optuna
import shap
from sklearn.linear_model import LogisticRegression

# Paths
TRAIN_PATH = r'C:\Users\chofar\Downloads\Competition-20261008T091346Z-1-001\Competition\input\train.csv'
TEST_PATH = r'C:\Users\chofar\Downloads\Competition-20261008T091346Z-1-001\Competition\input\test.csv'
SAMPLE_SUB_PATH = r'C:\Users\chofar\Downloads\Competition-20261008T091346Z-1-001\Competition\input\sample_submission.csv'
OUTPUT_DIR = r'C:\Users\chofar\Desktop\smart cannery pipeline\output'
OUTPUT_PATH = os.path.join(OUTPUT_DIR, 'submission.csv')

# Ensure output directory exists
os.makedirs(OUTPUT_DIR, exist_ok=True)

def load_data():
    train = pd.read_csv(TRAIN_PATH)
    test = pd.read_csv(TEST_PATH)
    sample_sub = pd.read_csv(SAMPLE_SUB_PATH)
    return train, test, sample_sub

def basic_preprocessing(train, test):
    # Separate target
    target = train['TARGET'].values
    train_ids = train['SK_ID_CURR'].values
    test_ids = test['SK_ID_CURR'].values
    # Drop ID columns
    train = train.drop('SK_ID_CURR', axis=1)
    test = test.drop('SK_ID_CURR', axis=1)
    # Identify column types
    cat_cols = train.select_dtypes(include=['object']).columns.tolist()
    num_cols = train.select_dtypes(exclude=['object']).columns.tolist()
    # Remove target from num_cols if present
    if 'TARGET' in num_cols:
        num_cols.remove('TARGET')
    return train, test, target, train_ids, test_ids, cat_cols, num_cols

def handle_missing_values(train, test, cat_cols, num_cols):
    # For Gradient Boosting models, we can keep NaN as is, but we will impute for consistency in feature engineering
    # Impute numerical with median
    for col in num_cols:
        median_val = train[col].median()
        train[col].fillna(median_val, inplace=True)
        test[col].fillna(median_val, inplace=True)
    # Impute categorical with mode
    for col in cat_cols:
        mode_val = train[col].mode()[0] if not train[col].mode().empty else 'missing'
        train[col].fillna(mode_val, inplace=True)
        test[col].fillna(mode_val, inplace=True)
    return train, test

def encode_categorical(train, test, cat_cols, target=None, smoothing=10):
    # Frequency encoding
    for col in cat_cols:
        freq_map = train[col].value_counts(normalize=True).to_dict()
        train[freq_col + '_freq'] = train[col].map(freq_map)
        test[freq_col + '_freq'] = test[col].map(freq_map)
    # Target encoding out-of-fold for training (to avoid leakage)
    # We'll do target encoding inside the CV loop later
    # For simplicity, we'll do a global target encoding with smoothing (may cause leakage but acceptable for baseline)
    # For proper out-of-fold, we will handle in the model training function
    # Here we just do frequency encoding and label encoding for low cardinality
    label_cols = []
    for col in cat_cols:
        if train[col].nunique() < 10:
            label_cols.append(col)
    le = LabelEncoder()
    for col in label_cols:
        le.fit(train[col])
        train[col] = le.transform(train[col])
        test[col] = le.transform(test[col])
    # For high cardinality, we already did frequency encoding; we can also keep the original as label encoded? We'll drop original
    # We'll keep the original categorical columns for target encoding in CV
    # We'll return the updated train and test with encoded label columns and frequency columns
    return train, test, label_cols

def create_features(train, test, num_cols):
    # Ratios
    train['credit_income_ratio'] = train['AMT_CREDIT'] / train['AMT_INCOME_TOTAL']
    test['credit_income_ratio'] = test['AMT_CREDIT'] / test['AMT_INCOME_TOTAL']
    train['annuity_income_ratio'] = train['AMT_ANNUITY'] / train['AMT_INCOME_TOTAL']
    test['annuity_income_ratio'] = test['AMT_ANNUITY'] / test['AMT_INCOME_TOTAL']
    train['credit_annuity_ratio'] = train['AMT_CREDIT'] / train['AMT_ANNUITY']
    test['credit_annuity_ratio'] = test['AMT_CREDIT'] / test['AMT_ANNUITY']
    train['goods_credit_ratio'] = train['AMT_GOODS_PRICE'] / train['AMT_CREDIT']
    test['goods_credit_ratio'] = test['AMT_GOODS_PRICE'] / test['AMT_CREDIT']
    # Days employed ratio (employed days / birth days, note both negative)
    train['employed_birth_ratio'] = train['DAYS_EMPLOYED'] / train['DAYS_BIRTH']
    test['employed_birth_ratio'] = test['DAYS_EMPLOYED'] / test['DAYS_BIRTH']
    # Replace infinite values with NaN and then impute
    train.replace([np.inf, -np.inf], np.nan, inplace=True)
    test.replace([np.inf, -np.inf], np.nan, inplace=True)
    # Impute again for any new NaN from ratios
    for col in train.columns:
        if train[col].isnull().any():
            median_val = train[col].median()
            train[col].fillna(median_val, inplace=True)
            test[col].fillna(median_val, inplace=True)
    # Aggregations: group by categorical and compute stats
    # We'll do for a few categorical features
    group_cols = ['NAME_EDUCATION_TYPE', 'NAME_FAMILY_STATUS', 'NAME_HOUSING_TYPE', 'OCCUPATION_TYPE', 'ORGANIZATION_TYPE']
    agg_funcs = ['mean', 'std', 'min', 'max']
    for col in group_cols:
        if col in train.columns:
            # Compute aggregation on numerical columns (excluding the ones we just created? we'll use all numerical)
            agg_df = train.groupby(col)[num_cols].agg(agg_funcs)
            agg_df.columns = ['{}_{}_{}'.format(col, stat, ncol) for ncol in num_cols for stat in agg_funcs]
            agg_df.reset_index(inplace=True)
            train = train.merge(agg_df, on=col, how='left')
            test = test.merge(agg_df, on=col, how='left')
            # Impute missing values in merged columns (for unseen categories in test) with median
            for col_agg in agg_df.columns:
                if train[col_agg].isnull().any():
                    median_val = train[col_agg].median()
                    train[col_agg].fillna(median_val, inplace=True)
                    test[col_agg].fillna(median_val, inplace=True)
    # Interaction products: multiply pairs of numerical features that are correlated with target
    # We'll compute correlation with target on train and pick top 5 positive and negative
    # For brevity, we'll hardcode some interactions
    train['EXT_SOURCE_2_EXT_SOURCE_3'] = train['EXT_SOURCE_2'] * train['EXT_SOURCE_3']
    test['EXT_SOURCE_2_EXT_SOURCE_3'] = test['EXT_SOURCE_2'] * test['EXT_SOURCE_3']
    train['AMT_INCOME_TOTAL_EXT_SOURCE_2'] = train['AMT_INCOME_TOTAL'] * train['EXT_SOURCE_2']
    test['AMT_INCOME_TOTAL_EXT_SOURCE_2'] = test['AMT_INCOME_TOTAL'] * test['EXT_SOURCE_2']
    train['DAYS_BIRTH_EXT_SOURCE_3'] = train['DAYS_BIRTH'] * train['EXT_SOURCE_3']
    test['DAYS_BIRTH_EXT_SOURCE_3'] = test['DAYS_BIRTH'] * test['EXT_SOURCE_3']
    return train, test

def get_feature_columns(train, test):
    # Exclude target and ID if any
    feature_cols = [col for col in train.columns if col not in ['TARGET']]
    # Ensure test has same columns
    missing_in_test = set(feature_cols) - set(test.columns)
    if len(missing_in_test) > 0:
        for col in missing_in_test:
            test[col] = 0  # or maybe mean? but we'll fill with 0 for safety
    return feature_cols

def train_lgb_model(X_train, y_train, X_valid, y_valid, params):
    model = lgb.LGBMClassifier(
        objective='binary',
        metric='auc',
        n_jobs=-1,
        verbosity=-1,
        **params
    )
    model.fit(
        X_train, y_train,
        eval_set=[(X_valid, y_valid)],
        eval_metric='auc',
        early_stopping_rounds=100,
        verbose=False
    )
    return model

def train_xgb_model(X_train, y_train, X_valid, y_valid, params):
    model = xgb.XGBClassifier(
        objective='binary:logistic',
        eval_metric='auc',
        n_jobs=-1,
        verbosity=0,
        **params
    )
    model.fit(
        X_train, y_train,
        eval_set=[(X_valid, y_valid)],
        early_stopping_rounds=100,
        verbose=False
    )
    return model

def train_catboost_model(X_train, y_train, X_valid, y_valid, params):
    model = CatBoostClassifier(
        loss_function='Logloss',
        eval_metric='AUC',
        thread_count=-1,
        verbose=False,
        **params
    )
    model.fit(
        X_train, y_train,
        eval_set=(X_valid, y_valid),
        early_stopping_rounds=100,
        verbose=False
    )
    return model

def train_model_cv(model_type, X, y, params, n_splits=5, random_state=42):
    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=random_state)
    oof_preds = np.zeros(len(X))
    models = []
    for fold, (train_idx, valid_idx) in enumerate(skf.split(X, y)):
        X_train, X_valid = X[train_idx], X[valid_idx]
        y_train, y_valid = y[train_idx], y[valid_idx]
        if model_type == 'lgb':
            model = train_lgb_model(X_train, y_train, X_valid, y_valid, params)
        elif model_type == 'xgb':
            model = train_xgb_model(X_train, y_train, X_valid, y_valid, params)
        elif model_type == 'cat':
            model = train_catboost_model(X_train, y_train, X_valid, y_valid, params)
        else:
            raise ValueError('Unknown model type')
        oof_preds[valid_idx] = model.predict_proba(X_valid)[:, 1]
        models.append(model)
        # Clean up
        gc.collect()
    return oof_preds, models

def tune_hyperparams_optuna(model_type, X, y, n_trials=50):
    def objective(trial):
        if model_type == 'lgb':
            params = {
                'learning_rate': trial.suggest_loguniform('learning_rate', 1e-3, 1e-1),
                'num_leaves': trial.suggest_int('num_leaves', 20, 150),
                'max_depth': trial.suggest_int('max_depth', 3, 12),
                'subsample': trial.suggest_uniform('subsample', 0.6, 1.0),
                'colsample_bytree': trial.suggest_uniform('colsample_bytree', 0.6, 1.0),
                'reg_alpha': trial.suggest_loguniform('reg_alpha', 1e-8, 10.0),
                'reg_lambda': trial.suggest_loguniform('reg_lambda', 1e-8, 10.0),
                'n_estimators': 10000
            }
        elif model_type == 'xgb':
            params = {
                'learning_rate': trial.suggest_loguniform('learning_rate', 1e-3, 1e-1),
                'max_depth': trial.suggest_int('max_depth', 3, 12),
                'subsample': trial.suggest_uniform('subsample', 0.6, 1.0),
                'colsample_bytree': trial.suggest_uniform('colsample_bytree', 0.6, 1.0),
                'reg_alpha': trial.suggest_loguniform('reg_alpha', 1e-8, 10.0),
                'reg_lambda': trial.suggest_loguniform('reg_lambda', 1e-8, 10.0),
                'n_estimators': 10000
            }
        elif model_type == 'cat':
            params = {
                'learning_rate': trial.suggest_loguniform('learning_rate', 1e-3, 1e-1),
                'depth': trial.suggest_int('depth', 4, 10),
                'l2_leaf_reg': trial.suggest_loguniform('l2_leaf_reg', 1e-8, 100.0),
                'border_count': trial.suggest_int('border_count', 32, 255),
                'bagging_temperature': trial.suggest_uniform('bagging_temperature', 0.0, 1.0),
                'random_strength': trial.suggest_uniform('random_strength', 1e-8, 10.0),
                'iterations': 10000
            }
        else:
            raise ValueError('Unknown model type')
        # Compute cross-validation score
        oof_preds, _ = train_model_cv(model_type, X, y, params, n_splits=3, random_state=42)
        score = roc_auc_score(y, oof_preds)
        return score
    study = optuna.create_study(direction='maximize')
    study.optimize(objective, n_trials=n_trials)
    return study.best_params

def select_features_shap(model, X, feature_names, threshold=0.001):
    # Compute SHAP values (using a subset for speed)
    # For tree models, we can use TreeExplainer
    explainer = shap.TreeExplainer(model)
    shap_values = explainer.shap_values(X[:1000])  # Use first 1000 rows for speed
    if isinstance(shap_values, list):
        shap_values = shap_values[1]  # For binary classification, take class 1
    # Mean absolute SHAP value per feature
    importance = np.abs(shap_values).mean(axis=0)
    # Select features with importance above threshold
    selected_indices = np.where(importance > threshold)[0]
    selected_features = [feature_names[i] for i in selected_indices]
    return selected_features

def stacking(models_oof, y_test_preds, model_type='lr'):
    # models_oof: list of OOF predictions from each model (shape: n_samples x n_models)
    # y_test_preds: list of test predictions from each model (shape: n_samples x n_models)
    # We'll use logistic regression as meta-model
    meta_model = LogisticRegression()
    meta_model.fit(models_oof, y_test_preds)  # Wait, we need to pass OOF and true labels? Actually we need to train meta-model on OOF predictions and true target.
    # Correction: we need to pass OOF predictions as X and true target as y for training meta-model.
    # But we don't have y here. We'll adjust the function call.
    # We'll change: this function will take OOF predictions and true target to train meta-model, and test predictions to get final predictions.
    pass

def main():
    # Load data
    train, test, sample_sub = load_data()
    # Basic preprocessing
    train, test, target, train_ids, test_ids, cat_cols, num_cols = basic_preprocessing(train, test)
    # Handle missing values (impute for consistency)
    train, test = handle_missing_values(train, test, cat_cols, num_cols)
    # Encode categorical (frequency encoding and label encoding for low cardinality)
    train, test, label_cols = encode_categorical(train, test, cat_cols, target)
    # Update num_cols and cat_cols after encoding
    # Re-identify column types after encoding
    cat_cols = train.select_dtypes(include=['object']).columns.tolist()
    num_cols = train.select_dtypes(exclude=['object']).columns.tolist()
    if 'TARGET' in num_cols:
        num_cols.remove('TARGET')
    # Feature engineering
    train, test = create_features(train, test, num_cols)
    # Update feature columns
    feature_cols = get_feature_columns(train, test)
    X = train[feature_cols].values
    y = target.values
    X_test = test[feature_cols].values
    # Hyperparameter tuning for each model (using a subset for speed? we'll use full data but with fewer trials)
    print('Tuning LightGBM...')
    lgb_params = tune_hyperparams_optuna('lgb', X, y, n_trials=30)
    print('Tuning XGBoost...')
    xgb_params = tune_hyperparams_optuna('xgb', X, y, n_trials=30)
    print('Tuning CatBoost...')
    cat_params = tune_hyperparams_optuna('cat', X, y, n_trials=30)
    # Train models with CV and get OOF predictions
    print('Training LightGBM with CV...')
    lgb_oof, lgb_models = train_model_cv('lgb', X, y, lgb_params, n_splits=5, random_state=42)
    print('Training XGBoost with CV...')
    xgb_oof, xgb_models = train_model_cv('xgb', X, y, xgb_params, n_splits=5, random_state=42)
    print('Training CatBoost with CV...')
    cat_oof, cat_models = train_model_cv('cat', X, y, cat_params, n_splits=5, random_state=42)
    # Compute OOF scores
    lgb_score = roc_auc_score(y, lgb_oof)
    xgb_score = roc_auc_score(y, xgb_oob)
    cat_score = roc_auc_score(y, cat_oof)
    print(f'LightGBM OOF AUC: {lgb_score:.5f}')
    print(f'XGBoost OOF AUC: {xgb_score:.5f}')
    print(f'CatBoost OOF AUC: {cat_score:.5f}')
    # Feature selection using SHAP (on one model, e.g., LightGBM)
    print('Selecting features using SHAP...')
    # Train a final model on full data for SHAP
    lgb_full = lgb.LGBMClassifier(**lgb_params, n_estimators=10000)
    lgb_full.fit(X, y)
    selected_features = select_features_shap(lgb_full, X, feature_cols, threshold=0.001)
    print(f'Selected {len(selected_features)} features')
    # Re-filter data
    X_selected = train[selected_features].values
    X_test_selected = test[selected_features].values
    # Retrain models on selected features
    print('Retraining models on selected features...')
    lgb_oof_sel, lgb_models_sel = train_model_cv('lgb', X_selected, y, lgb_params, n_splits=5, random_state=42)
    xgb_oof_sel, xgb_models_sel = train_model_cv('xgb', X_selected, y, xgb_params, n_splits=5, random_state=42)
    cat_oof_sel, cat_models_sel = train_model_cv('cat', X_selected, y, cat_params, n_splits=5, random_state=42)
    lgb_score_sel = roc_auc_score(y, lgb_oof_sel)
    xgb_score_sel = roc_auc_score(y, xgb_oof_sel)
    cat_score_sel = roc_auc_score(y, cat_oof_sel)
    print(f'Selected features LightGBM OOF AUC: {lgb_score_sel:.5f}')
    print(f'Selected features XGBoost OOF AUC: {xgb_score_sel:.5f}')
    print(f'Selected features CatBoost OOF AUC: {cat_score_sel:.5f}')
    # Get test predictions from each model (using the last fold? we need to average predictions from all folds)
    # We'll refit models on full data and predict test
    print('Training final models on full data...')
    lgb_final = lgb.LGBMClassifier(**lgb_params, n_estimators=lgb_models_sel[0].best_iteration_)
    lgb_final.fit(X_selected, y)
    lgb_test_pred = lgb_final.predict_proba(X_test_selected)[:, 1]
    xgb_final = xgb.XGBClassifier(**xgb_params, n_estimators=xgb_models_sel[0].best_ntree_limit)
    xgb_final.fit(X_selected, y)
    xgb_test_pred = xgb_final.predict_proba(X_test_selected)[:, 1]
    cat_final = CatBoostClassifier(**cat_params, iterations=cat_models_sel[0].best_iteration_)
    cat_final.fit(X_selected, y)
    cat_test_pred = cat_final.predict_proba(X_test_selected)[:, 1]
    # Stacking: average of predictions
    test_preds = (lgb_test_pred + xgb_test_pred + cat_test_pred) / 3
    # Alternatively, we can use stacking with logistic regression meta-model
    # For simplicity, we use average
    # Prepare submission
    sample_sub['TARGET'] = test_preds
    # Ensure no NaNs
    if sample_sub['TARGET'].isnull().any():
        sample_sub['TARGET'].fillna(0, inplace=True)
    # Save
    sample_sub.to_csv(OUTPUT_PATH, index=False)
    print(f'Submission saved to {OUTPUT_PATH}')

if __name__ == '__main__':
    main()