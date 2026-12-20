import yfinance as yf

def obter_historico(ticker):
    df = yf.Ticker(ticker).history(period='3mo', interval='1d', auto_adjust=True)
    if df.empty or 'Close' not in df:
        raise ValueError(f'Sem cotacoes para {ticker}')
    return [{'data_cotacao':idx.to_pydatetime(), 'preco':float(preco)} for idx,preco in df['Close'].dropna().items()]
