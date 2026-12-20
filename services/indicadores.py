import pandas as pd

def calcular(precos):
    s=pd.Series([float(x['preco']) for x in precos])
    if len(s)<21: return None
    sma=s.rolling(20,min_periods=20).mean().iloc[-1]
    delta=s.diff()
    ganho=delta.clip(lower=0).ewm(alpha=1/14,adjust=False,min_periods=14).mean()
    perda=(-delta.clip(upper=0)).ewm(alpha=1/14,adjust=False,min_periods=14).mean()
    g,p=float(ganho.iloc[-1]),float(perda.iloc[-1])
    rsi=100.0 if p==0 and g>0 else (50.0 if p==0 else 100-100/(1+g/p))
    return float(sma),rsi
