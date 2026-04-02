import requests
import json

def exporta_dados(parametros, metodo):
    url = f"https://ws1.soc.com.br/WebSoc/exportadados?parametro=" + json.dumps(parametros)
    headers = {"Content-Type": "application/json"}
    
    http_method = getattr(requests, metodo.lower())
    response = http_method(url, headers=headers)
    
    if response.status_code == 200:
        if not response.text:
            data = response.json()
            return data
        else:
            # print(f"Response text: {response.text!r}")
            text = response.text.strip().lower()
           
            # Casos de retorno vazio ou mensagens conhecidas
            if any(palavra in text for palavra in [
                "sem resultado",
                "sem conteudo",
                "sem conteúdo",
                "nenhum registro encontrado"
            ]):
                print(response.text)
                return []

            # # Se o retorno não parece um JSON, trata como vazio também
            if not (text.startswith("{") or text.startswith("[")):
                print(response.text)
                return []

            # Caso contrário, é um JSON válido → faz o parse
            else:
                data = json.loads(response.text)
                return data
    else:
        raise Exception(
            f"Falha no get exporta dados. "
            f"Status: {response.status_code} - "
            f"Resposta: {response.text}"
        )
    