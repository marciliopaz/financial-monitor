from prefect import flow

if __name__=='__main__':
    for arquivo,funcao,nome,intervalo in [
        ('coleta_mercado','coleta_mercado','coleta-mercado',900),
        ('calculo_indicadores','calculo_indicadores','calculo-indicadores',None),
        ('geracao_alertas','geracao_alertas','geracao-alertas',None),
    ]:
        origem=flow.from_source(source='/opt/prefect',entrypoint=f'flows/{arquivo}.py:{funcao}')
        opcoes={'name':nome,'work_pool_name':'financial-monitor','build':False,'push':False}
        if intervalo:opcoes['interval']=intervalo
        origem.deploy(**opcoes)
        print('Deployment registrado:',nome)
