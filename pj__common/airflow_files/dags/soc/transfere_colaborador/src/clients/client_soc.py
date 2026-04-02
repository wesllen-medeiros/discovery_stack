import requests

SOAP_URL = "https://ws1.soc.com.br/WSSoc/services/TransferenciaFuncionarioWs"

    
def post_transfere_colaborador(xml_data):
    headers = {
        "Content-Type": "text/xml; charset=utf-8",
        "SOAPAction": ""
    } 

    response = requests.post(SOAP_URL, headers=headers, data=xml_data)
    print(response)
    
    if response.status_code >= 200 and response.status_code < 300:
        return response.text
    else:
        print(f"Erro HTTP ocorrido: {response.status_code}")
        print(f"Resposta do servidor: {response.text}")
        
        if response.status_code == 500:
            response.raise_for_status()
            return "Erro interno do servidor (500)"
        elif response.status_code == 405:
            response.raise_for_status()
            return "Método não permitido (405)"
        else:
            response.raise_for_status()
            return f"Erro inesperado: {response.status_code}"
        
        
    return "aquiiiiiiiiiii"
