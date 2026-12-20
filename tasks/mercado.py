from prefect import task
from services.yahoo_finance import obter_historico
from database.repositorios import salvar_historico

@task(retries=3,retry_delay_seconds=[5,15,30],name='coletar-e-persistir')
def coletar_ativo(ticker):
    linhas=obter_historico(ticker)
    quantidade=salvar_historico(ticker,linhas)
    return {'ticker':ticker,'registros':quantidade}
