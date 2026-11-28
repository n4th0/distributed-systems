"""Contextos TLS (certificado autofirmado) para los sockets de CENTRAL y los clientes HTTPS."""
import ssl


def server_context(cert_file, key_file):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(cert_file, key_file)
    return ctx


def client_context(ca_file=None, verify=True):
    """verify=True valida el certificado de CENTRAL contra `ca_file` (el propio autofirmado)."""
    if not verify:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    else:
        ctx = ssl.create_default_context(cafile=ca_file)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


def requests_verify(ca_file=None, verify=True):
    """Valor del parámetro `verify` de la librería requests."""
    if not verify:
        return False
    return ca_file or True
