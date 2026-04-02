import re
from unidecode import unidecode
import pandas as pd
import numpy as np
import json

def normalize_columns(cols):
    new_cols = []
    for c in cols:
        # remover acentos
        c = unidecode(str(c))
        # transformar em minúsculo
        c = c.lower()
        # remover espaços (não substituir por _)
        c = re.sub(r'[^0-9a-zA-Z]+', '', c)
        # remover underscores duplos e no fim
        c = re.sub(r'_+', '_', c).strip('_')
        new_cols.append(c)
    return new_cols

def normalize_bitrix_data(data):
    # Caso o JSON seja uma lista direta
    if isinstance(data, list):
        return pd.DataFrame(data)
    
    # Caso não seja dicionário, retorna DF vazio
    if not isinstance(data, dict):
        return pd.DataFrame()

    # Extrai o campo 'result' se existir
    result = data.get("result", data)
    
    # Pode ser que o result já seja uma lista de itens
    if isinstance(result, list):
        return pd.DataFrame(result)
    
    items = result.get("item", result)
    
    if isinstance(items, dict):
        items = [items]
    elif not isinstance(items, list):
        items = []

    return pd.DataFrame(items)

def _clean_cell(v):
    # Trata listas/arrays diretamente
    import numpy as np
    if isinstance(v, (list, np.ndarray)):
        return str(v) if len(v) > 0 else None

    if v is None or v is pd.NaT:
        return None

    try:
        if pd.isna(v):
            return None
    except Exception:
        pass

    if isinstance(v, pd.Timestamp):
        try:
            return (v.tz_convert(None).to_pydatetime()
                    if v.tzinfo is not None else v.to_pydatetime())
        except Exception:
            return None
    return v


def sanitize_df(df):
    def clean_val(v):
        if isinstance(v, (list, np.ndarray)):
            return json.dumps(v) if len(v) > 0 else None
        return v
    return df.applymap(clean_val)

def explode_all_list_columns(df):
    """
    Explode todas as colunas que contenham listas (arrays) no DataFrame.
    Mantém as demais colunas intactas.
    """
    for col in df.columns:
        if df[col].apply(lambda x: isinstance(x, list)).any():
            df = df.explode(col, ignore_index=True)
    return df


# Limites ClickHouse (DateTime32)
CH_MIN_DATETIME = pd.Timestamp("1970-01-01 00:00:00")
CH_MAX_DATETIME = pd.Timestamp("2106-02-07 06:28:15")

def sanitize_datetime_columns(df: pd.DataFrame, datetime_cols: list[str]) -> pd.DataFrame:
    """
    Converte datas no formato brasileiro (dd/mm/YYYY) garantindo:
      - branco continua NaT
      - sem inversão de dia/mês
      - sem warnings do Pandas
      - correção de datas fora do range do ClickHouse
    """
    for col in datetime_cols:
        if col not in df.columns:
            continue

        # Converte apenas datas válidas
        df[col] = pd.to_datetime(
            df[col],
            format="%d/%m/%Y",
            errors="coerce"
        )

        # Corrige apenas valores não nulos
        mask = df[col].notna()

        df.loc[mask & (df[col] < CH_MIN_DATETIME), col] = CH_MIN_DATETIME
        df.loc[mask & (df[col] > CH_MAX_DATETIME), col] = CH_MAX_DATETIME

    return df

def sanitize_boolean_columns(df: pd.DataFrame, bool_cols: list[str]) -> pd.DataFrame:
    """
    Converte colunas booleanas (True/False, None, NaN, strings etc.) em inteiros (0/1),
    compatíveis com UInt8 no ClickHouse.
    """
    for col in bool_cols:
        if col not in df.columns:
            continue

        # converte tudo para boolean
        df[col] = (
            df[col]
            .replace([np.inf, -np.inf], np.nan)
            .astype(str)
            .str.lower()
            .replace({"true": True, "false": False, "1": True, "0": False, "nan": np.nan})
        )

        df[col] = df[col].fillna(False).astype(bool).astype(int)
    return df



