import json
from pathlib import Path
from prefect import flow,unmapped
from tasks.alertas import avaliar_ativo

@flow(name='geracao-alertas',log_prints=True)
def geracao_alertas():
    pasta=Path(__file__).resolve().parents[1]/'config'
    ativos=json.loads((pasta/'ativos.json').read_text())['ativos']
    regras=json.loads((pasta/'regras_alertas.json').read_text())
    resultados=[f.result() for f in avaliar_ativo.map(ativos,unmapped(regras))]
    print('Alertas:',resultados)
    return resultados

if __name__=='__main__':geracao_alertas()
