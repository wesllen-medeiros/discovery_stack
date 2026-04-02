import secrets
import uuid
import hashlib
import base64
from datetime import datetime, timedelta, timezone

CODIGO_RESPONSAVEL = "17863"

def formata_xml_datetime(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')

def gerar_wsse_security_header(password):
    created = datetime.now(timezone.utc)
    expires = created + timedelta(seconds=60)
    nonce_raw = secrets.token_bytes(16)
    nonce_b64 = base64.b64encode(nonce_raw).decode('utf-8')

    digest_input = nonce_raw + formata_xml_datetime(created).encode('utf-8') + password.encode('utf-8')
    sha1_digest = hashlib.sha1(digest_input).digest()
    password_digest = base64.b64encode(sha1_digest).decode('utf-8')

    return {
        "created": formata_xml_datetime(created),
        "expires": formata_xml_datetime(expires),
        "nonce": nonce_b64,
        "password_digest": password_digest,
        "timestamp_id": f"TS-{uuid.uuid4().hex}",
        "username_token_id": f"UsernameToken-{uuid.uuid4().hex}"
    }
  
def build_soap_request(body,login_info,empresa_principal,identificacao):
    security_data = gerar_wsse_security_header(login_info["password"]) 
    return f"""
        <soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns:ser="http://services.soc.age.com/">
            <soapenv:Header>
                <wsse:Security xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd" xmlns:wsu="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">
                    <wsu:Timestamp wsu:Id="{security_data['timestamp_id']}">
                    <wsu:Created>{security_data['created']}</wsu:Created>
                    <wsu:Expires>{security_data['expires']}</wsu:Expires>
                    </wsu:Timestamp>
                    <wsse:UsernameToken wsu:Id="{security_data['username_token_id']}">
                        <wsse:Username>{login_info["user"]}</wsse:Username>
                        <wsse:Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">{security_data['password_digest']}</wsse:Password>
                        <wsse:Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary"> {security_data['nonce']}</wsse:Nonce>
                        <wsu:Created>{security_data['created']}</wsu:Created>
                    </wsse:UsernameToken>
                </wsse:Security>
            </soapenv:Header>
            <soapenv:Body>
                {body["body_inicio"]}
                <{identificacao}>
                    <chaveAcesso>{login_info["password"]}</chaveAcesso>
                    <codigoEmpresaPrincipal>{empresa_principal}</codigoEmpresaPrincipal>
                    <codigoResponsavel>{CODIGO_RESPONSAVEL}</codigoResponsavel>
                    <codigoUsuario>{login_info["user_cod"]}</codigoUsuario>
                </{identificacao}>
                {body["body_conteudo"]}
                {body["body_fim"]}
            </soapenv:Body>
        </soapenv:Envelope>
    """
    
