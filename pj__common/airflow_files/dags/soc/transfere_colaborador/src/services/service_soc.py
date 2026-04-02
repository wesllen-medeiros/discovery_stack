import json
import xmltodict
from transfere_colaborador.src.clients.client_soc import post_transfere_colaborador
from utils.soc_xml import build_soap_request
     
def processar_retorno(xml):
    xml_response = xml
    dict_data = xmltodict.parse(xml_response)
    json_data = json.dumps(dict_data, indent=4, ensure_ascii=False)

    return json_data

def obter_codigo_empresa(empresas, unidade, empresa_apenas_consulta):
    codigo_empresa = None
    codigo_apenas_consulta = None

    for empresa in empresas:
        nome_unidade = empresa.get("NOMEUNIDADE")
        nome_empresa = empresa.get("NOMEEMPRESA").upper()
        codigo = empresa.get("CODIGOEMPRESA")
        
        if unidade == nome_unidade:
            codigo_empresa = codigo
        
        if empresa_apenas_consulta == nome_empresa:
            codigo_apenas_consulta = codigo

        if codigo_empresa and codigo_apenas_consulta:
            break

    return codigo_empresa, codigo_apenas_consulta


def criar_corpo_transferencia(df_row, codigo_empresa, codigo_apenas_consulta):
    nome_unidade = f"{df_row[1]} (APENAS CONSULTA)"
    corpo_transferencia = f"""
        <copiaFichaClinica>true</copiaFichaClinica>
        <tipoFichaCopia>
            <acidente>true</acidente>
            <admissional>true</admissional>
            <avaliacaoFisica>true</avaliacaoFisica>
            <checkup>true</checkup>
            <consulta>true</consulta>
            <consultaAssist>true</consultaAssist>
            <demissional>true</demissional>
            <enfermagem>true</enfermagem>
            <especial>true</especial>
            <licencaMedica>true</licencaMedica>
            <mudancaFuncao>true</mudancaFuncao>
            <periodico>true</periodico>
            <qualidadeVida>true</qualidadeVida>
            <retornoConsulta>true</retornoConsulta>
            <retornoTrabalho>true</retornoTrabalho>
            <terceiros>true</terceiros>
        </tipoFichaCopia>
        <copiaSocGed>true</copiaSocGed>
        <valorizarExamesNaoCobradoNoDestino>true</valorizarExamesNaoCobradoNoDestino>
        <copiaHistoricoLaboral>true</copiaHistoricoLaboral>
        <esocial>true</esocial>
        <copiaCadastroMedico>true</copiaCadastroMedico>
        <copiaHistoricoVacinas>true</copiaHistoricoVacinas>
        <codEmpresa>{codigo_empresa}</codEmpresa>
        <codEmpresaDestino>{codigo_apenas_consulta}</codEmpresaDestino>
        <unidadeCod>{df_row[0]}</unidadeCod>
        <unidadeNome>{nome_unidade}</unidadeNome>
        <criarCargo>true</criarCargo>
        <criarSetor>true</criarSetor>
        <criarUnidade>true</criarUnidade>
        <criarFuncionario>true</criarFuncionario>
        <funcionarioCod>{df_row[7]}</funcionarioCod>
        <funcionarioNome>{df_row[8]}</funcionarioNome>
        <funcionarioChaveProcura>cod</funcionarioChaveProcura>
    """
    return corpo_transferencia

def transferir_funcionario(login_info, empresa_principal, df_row, empresas):
    unidade = df_row[1]
    empresa_apenas_consulta = f"{unidade.split(' - ')[1]} (APENAS CONSULTA)".upper()

    codigo_empresa, codigo_apenas_consulta = obter_codigo_empresa(empresas, unidade, empresa_apenas_consulta)
    corpo_transferencia = criar_corpo_transferencia(df_row, codigo_empresa, codigo_apenas_consulta)

    body_inicio = """
        <ser:transferirFuncionario>
            <transferencia>
    """
    body_fim = """
            </transferencia>
        </ser:transferirFuncionario>     
    """
    body = {
        "body_inicio": body_inicio,
        "body_fim": body_fim,
        "body_conteudo": corpo_transferencia
    }

    identificacao = "identificacaoVo"
    soap_request = build_soap_request(body, login_info, empresa_principal, identificacao)
    requisicao = post_transfere_colaborador(soap_request)
    retorno_processado = processar_retorno(requisicao)
    codigo_msg = retorno_processado["soap:Envelope"]["soap:Body"]["ns2:incluirSolicitacaoResponse"]["ProcessamentoAssincronoRetorno"]["informacaoGeral"]["codigoMensagem"]
   
    



