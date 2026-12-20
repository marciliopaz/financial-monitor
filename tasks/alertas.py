from prefect import task
from database.repositorios import obter_ultimo_indicador,salvar_alerta

@task(name='avaliar-alertas')
def avaliar_ativo(ticker,regras):
    row=obter_ultimo_indicador(ticker)
    if not row:return {'ticker':ticker,'alertas':0}
    avisos=[]
    rsi=float(row['rsi14'])
    if rsi>regras['rsi_sobrecomprado']: avisos.append(('RSI_ALTO',f'RSI {rsi:.2f} acima do limite'))
    if rsi<regras['rsi_sobrevendido']: avisos.append(('RSI_BAIXO',f'RSI {rsi:.2f} abaixo do limite'))
    alvo=regras.get('precos_alvo',{}).get(ticker)
    if alvo is not None and float(row['preco'])>float(alvo): avisos.append(('PRECO_ALVO',f'Preco acima de {alvo}'))
    for tipo,mensagem in avisos:salvar_alerta(ticker,row['data_cotacao'],tipo,mensagem)
    return {'ticker':ticker,'alertas':len(avisos)}
