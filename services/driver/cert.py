"""Telefon tarayıcıları GPS'i yalnızca HTTPS sayfalarda verir.

Bu modül, yerel ağda kullanmak için ücretsiz, kendinden imzalı (self-signed) bir sertifika üretir.
Telefon ilk açılışta "bağlantı gizli değil" uyarısı gösterir; bu sertifikayı biz ürettiğimiz için normaldir.
Gerçek bir kurulumda alan adı + ücretsiz Let's Encrypt sertifikası kullanılır.
"""
import ipaddress
import json
import socket
from datetime import datetime, timedelta, timezone
from pathlib import Path

CERT_DIR = Path(".certs")          # nokta ile başladığı için GitHub'a yüklenmez


def lan_ips() -> list[str]:
    """Bilgisayarın yerel ağ (Wi-Fi) IP adresleri; telefon bu adresle bağlanır."""
    ips = set()
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))          # paket gönderilmez; sadece hangi ağ kartının kullanıldığını öğrenir
        ips.add(s.getsockname()[0])
        s.close()
    except OSError:
        pass
    try:
        ips.update(a for a in socket.gethostbyname_ex(socket.gethostname())[2] if not a.startswith("127."))
    except OSError:
        pass
    return sorted(ips)


def ensure_cert() -> tuple[str, str, list[str]]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    ips = lan_ips()
    crt, key, meta = CERT_DIR / "driver.crt", CERT_DIR / "driver.key", CERT_DIR / "ips.json"
    if crt.exists() and key.exists() and meta.exists() and set(ips) <= set(json.loads(meta.read_text())):
        return str(crt), str(key), ips

    CERT_DIR.mkdir(exist_ok=True)
    pkey = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Rota Optimizasyonu - Surucu (yerel)")])
    alt = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    alt += [x509.IPAddress(ipaddress.ip_address(ip)) for ip in ips]
    now = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(pkey.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=825))
            .add_extension(x509.SubjectAlternativeName(alt), critical=False)
            .sign(pkey, hashes.SHA256()))
    key.write_bytes(pkey.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                       serialization.NoEncryption()))
    crt.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    meta.write_text(json.dumps(ips))
    return str(crt), str(key), ips
