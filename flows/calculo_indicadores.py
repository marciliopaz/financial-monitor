import json
from pathlib import Path
from prefect import flow
from tasks.indicadores import calcular_ativo

@flow(name='calculo-indicadores',log_prints=True)
def calculo_indicadores():
    ativos=json.loads((Path(__file__).resolve().parents[1]/'config/ativos.json').read_text())['ativos']
    resultados=[f.result() for f in calcular_ativo.map(ativos)]
    print('Indicadores:',resultados)
    return resultados

if __name__=='__main__':calculo_indicadores()
