import os
import sys
import json
from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException
from strands import Agent, tool
from strands.models import BedrockModel
from pydantic import BaseModel, Field
import asyncio

# 1. Configurar cliente de Kubernetes (In-Cluster si está en K8s, si no local)
try:
    config.load_incluster_config()
except config.ConfigException:
    config.load_kube_config()

v1 = client.CoreV1Api()

# 2. Definir los parámetros de entrada desde variables de entorno
NAMESPACES_STR = os.getenv("TARGET_NAMESPACES", "default")
EXCLUDE_PODS_STR = os.getenv("EXCLUDED_POD_KEYWORDS", "")

target_namespaces = [ns.strip() for ns in NAMESPACES_STR.split(",") if ns.strip()]
excluded_keywords = [kw.strip() for kw in EXCLUDE_PODS_STR.split(",") if kw.strip()]

# 3. Herramienta (Tool) para extraer logs y detalles profundos si un pod falla
@tool(
    name="get_pod_diagnostics",
    description="Obtiene los logs detallados y el estado YAML de un pod que está fallando para hacer troubleshooting."
)
def get_pod_diagnostics(namespace: str, pod_name: str) -> str:
    try:
        # Obtener el estado detallado del Pod
        pod_info = v1.read_namespaced_pod(name=pod_name, namespace=namespace)
        pod_status_dict = v1.api_client.sanitize_for_serialization(pod_info.status)
        
        # Intentar obtener los logs del contenedor (últimas 50 líneas)
        try:
            logs = v1.read_namespaced_pod_log(name=pod_name, namespace=namespace, tail_lines=50)
        except Exception:
            logs = "No se pudieron recuperar los logs del contenedor."

        diagnostics = {
            "pod_status": pod_status_dict,
            "recent_logs": logs
        }
        return json.dumps(diagnostics, indent=2)
    except ApiException as e:
        return f"Error consultando la API de Kubernetes para {pod_name}: {e}"
bedrock_model = BedrockModel(
    model_id="amazon.nova-micro-v1:0"
)
# 4. Inicializar el agente de Strands apuntando al modelo más económico de Bedrock
# Pasamos las credenciales de AWS por entorno (o mediante IAM Roles para Service Accounts de EKS)
agent = Agent(
    model=bedrock_model,
    system_prompt=(
        "Eres un ingeniero DevOps experto en Kubernetes. Tu tarea es analizar los datos de diagnóstico "
        "de un Pod en estado erróneo (CrashLoopBackOff, Error, ImagePullBackOff, etc.), identificar "
        "la causa raíz exacta basándote en los logs y el estado proporcionado, y sugerir una solución clara "
        "y accionable para solucionarlo."
    ),
    tools=[get_pod_diagnostics]
)

def check_pods():
    print(f"Iniciando escaneo en namespaces: {target_namespaces}")
    print(f"Palabras clave excluidas: {excluded_keywords}")
    
    pods_with_issues = []

    for ns in target_namespaces:
        try:
            pods = v1.list_namespaced_pod(namespace=ns)
            for pod in pods.items:
                pod_name = pod.metadata.name
                
                # Filtrar si cumple con alguna exclusión por parámetro
                if any(kw in pod_name for kw in excluded_keywords):
                    continue
                
                # Evaluar si el pod no está "Ready" o tiene estados de error
                phase = pod.status.phase
                is_ready = False
                if pod.status.container_statuses:
                    is_ready = all(c.ready for c in pod.status.container_statuses)
                
                if phase != "Running" or not is_ready:
                    print(f"⚠️ Pod detectado con anomalías: {pod_name} en namespace [{ns}] (Fase: {phase})")
                    pods_with_issues.append((ns, pod_name))
                    
        except ApiException as e:
            print(f"Error listando pods en el namespace {ns}: {e}")

    # Si hay problemas, invocar al agente inteligente para el troubleshooting
    if not pods_with_issues:
        print("✅ Todos los pods bajo los criterios de búsqueda están estables y saludables.")
        return

    print(f"\n🔍 Iniciando fase de diagnóstico con Amazon Nova Micro para {len(pods_with_issues)} pods...")
    for ns, pod_name in pods_with_issues:
        prompt = f"Por favor, investiga qué le ocurre al pod '{pod_name}' en el namespace '{ns}'. Usa la herramienta de diagnóstico para extraer sus datos y genera un reporte de solución."
        
        try:
            # LLAMADA CORRECTA: Usando el método nativo asíncrono del SDK
            response = asyncio.run(agent.invoke_async(prompt))
            
            print("\n" + "="*60)
            print(f"🚨 REPORTE DE TROUBLESHOOTING: {pod_name} [{ns}]")
            print("="*60)
            
            # Verificamos si la respuesta tiene la propiedad '.content' o si es un string/objeto directo
            if hasattr(response, 'content'):
                print(response.content)
            elif hasattr(response, 'messages') and response.messages:
                # Algunas versiones devuelven el historial del agente, tomamos el último contenido
                print(response.messages[-1].content)
            else:
                print(response)
                
            print("="*60 + "\n")
            
        except Exception as e:
            print(f"Error durante la ejecución del agente: {e}")


if __name__ == "__main__":
    check_pods()