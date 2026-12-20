from datetime import timedelta

from prefect import flow
from prefect.automations import Automation
from prefect.events.actions import RunDeployment
from prefect.events.schemas.automations import EventTrigger


# Configurações do projeto
POOL = "financial-monitor"
ORIGEM = "/opt/prefect"


# --------------------------------------------------
# Registro dos Deployments
# --------------------------------------------------

def registrar(arquivo, funcao, nome, *, intervalo=None):

    fluxo = flow.from_source(
        source=ORIGEM,
        entrypoint=f"flows/{arquivo}.py:{funcao}",
    )

    opcoes = {
        "name": nome,
        "work_pool_name": POOL,
        "build": False,
        "push": False,
    }

    if intervalo is not None:
        opcoes["interval"] = intervalo

    deployment_id = fluxo.deploy(**opcoes)

    print(f"Deployment registrado: {nome}")

    return deployment_id


# --------------------------------------------------
# Registro das Automations
# --------------------------------------------------

def registrar_automation(nome, origem, destino_id):

    automation = Automation(
        name=nome,
        description=(
            "Executa o cálculo dos indicadores após a coleta "
            "de mercado ser concluída com sucesso."
            if nome == "01 - Calcular Indicadores"
            else
            "Executa a avaliação das regras de alerta "
            "após o cálculo dos indicadores."
        ),
        enabled=True,
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related={
                "prefect.resource.role": "flow",
                "prefect.resource.name": origem,
            },
            posture="Reactive",
            threshold=1,
            within=timedelta(seconds=0),
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=destino_id,
            )
        ],
    )

    try:
        existente = Automation.read(name=nome)

    except ValueError:
        automation.create()
        print(f"Automation criada: {nome}")

    else:
        existente.description = automation.description
        existente.trigger = automation.trigger
        existente.actions = automation.actions
        existente.enabled = True

        existente.update()

        print(f"Automation atualizada: {nome}")


# --------------------------------------------------
# Execução principal
# --------------------------------------------------

if __name__ == "__main__":

    # 1. Coleta de mercado
    registrar(
        arquivo="coleta_mercado",
        funcao="coleta_mercado",
        nome="coleta-mercado",
        intervalo=900,
    )

    # 2. Cálculo de indicadores
    id_indicadores = registrar(
        arquivo="calculo_indicadores",
        funcao="calculo_indicadores",
        nome="calculo-indicadores",
    )

    # 3. Geração de alertas
    id_alertas = registrar(
        arquivo="geracao_alertas",
        funcao="geracao_alertas",
        nome="geracao-alertas",
    )

    # Automation 01
    registrar_automation(
        nome="01 - Calcular Indicadores",
        origem="coleta-mercado",
        destino_id=id_indicadores,
    )

    # Automation 02
    registrar_automation(
        nome="02 - Gerar Alertas",
        origem="calculo-indicadores",
        destino_id=id_alertas,
    )

    print("\nConfiguração do financial-monitor concluída!")