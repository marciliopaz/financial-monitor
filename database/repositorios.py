from sqlalchemy import text
from database.conexao import obter_engine

def salvar_historico(ticker, linhas):
    sql = text("INSERT INTO cotacoes(ticker,data_cotacao,preco) VALUES(:ticker,:data_cotacao,:preco) ON CONFLICT(ticker,data_cotacao) DO UPDATE SET preco=EXCLUDED.preco")
    with obter_engine().begin() as con:
        for linha in linhas:
            con.execute(sql, {'ticker':ticker, **linha})
    return len(linhas)

def obter_precos(ticker):
    with obter_engine().connect() as con:
        return con.execute(text('SELECT data_cotacao,preco FROM cotacoes WHERE ticker=:ticker ORDER BY data_cotacao'),{'ticker':ticker}).mappings().all()

def salvar_indicador(ticker, data_cotacao, sma20, rsi14):
    with obter_engine().begin() as con:
        con.execute(text('INSERT INTO indicadores(ticker,data_cotacao,sma20,rsi14) VALUES(:t,:d,:s,:r) ON CONFLICT(ticker,data_cotacao) DO UPDATE SET sma20=EXCLUDED.sma20,rsi14=EXCLUDED.rsi14'), {'t':ticker,'d':data_cotacao,'s':sma20,'r':rsi14})

def obter_ultimo_indicador(ticker):
    with obter_engine().connect() as con:
        return con.execute(text('SELECT i.data_cotacao,i.sma20,i.rsi14,c.preco FROM indicadores i JOIN cotacoes c USING(ticker,data_cotacao) WHERE i.ticker=:t ORDER BY i.data_cotacao DESC LIMIT 1'),{'t':ticker}).mappings().first()

def salvar_alerta(ticker, data_cotacao, tipo, mensagem):
    with obter_engine().begin() as con:
        con.execute(text('INSERT INTO alertas(ticker,data_cotacao,tipo,mensagem) VALUES(:t,:d,:tipo,:m) ON CONFLICT DO NOTHING'),{'t':ticker,'d':data_cotacao,'tipo':tipo,'m':mensagem})
