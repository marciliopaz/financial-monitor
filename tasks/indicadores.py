from prefect import task
from database.repositorios import obter_precos,salvar_indicador
from services.indicadores import calcular

@task(name='calcular-indicador')
def calcular_ativo(ticker):
    precos=obter_precos(ticker)
    resultado=calcular(precos)
    if resultado is None: return {'ticker':ticker,'status':'historico insuficiente'}
    sma,rsi=resultado
    salvar_indicador(ticker,precos[-1]['data_cotacao'],sma,rsi)
    return {'ticker':ticker,'sma20':sma,'rsi14':rsi}
