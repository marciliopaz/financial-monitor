import json
from pathlib import Path
from prefect import flow,get_run_logger
from tasks.mercado import coletar_ativo

@flow(name='coleta-mercado',log_prints=True)
def coleta_mercado():
    ativos=json.loads((Path(__file__).resolve().parents[1]/'config/ativos.json').read_text())['ativos']
    futures=coletar_ativo.map(ativos)
    resultados=[]; falhas=[]
    for ticker,future in zip(ativos,futures):
        try:resultados.append(future.result())
        except Exception as exc:
            get_run_logger().error('Falha em %s: %s',ticker,type(exc).__name__)
            falhas.append(ticker)
    print('Coleta concluida:',resultados,'Falhas:',falhas)
    if falhas:raise RuntimeError(f'Coleta incompleta: {falhas}')
    return resultados

if __name__=='__main__':coleta_mercado()
