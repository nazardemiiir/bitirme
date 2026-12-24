"""Sürücü giriş servisini başlatır: telefondaki tarayıcı gerçek GPS'i buraya gönderir.

Telefon ve bilgisayar AYNI Wi-Fi ağında olmalı. Telefonda yazdırılan https:// adresini aç.
"""
import sys

import uvicorn

PORT = 8443

if __name__ == "__main__":
    try:
        from services.driver.cert import ensure_cert
        cert, key, ips = ensure_cert()
    except ImportError:
        print("⚠ Sürücü servisi için 'cryptography' paketi gerekli (ücretsiz):  pip install cryptography")
        sys.exit(1)
    print("\n📱 Sürücü sayfası — telefonda (aynı Wi-Fi) şu adreslerden birini aç:")
    for ip in ips or ["<bilgisayarın IP adresi>"]:
        print(f"     https://{ip}:{PORT}")
    print("   İlk açılışta 'Bağlantınız gizli değil' uyarısı çıkar: Gelişmiş → siteye devam et.")
    print("   (Sertifikayı biz ürettik; yerel ağdaki demo için normaldir.)\n")
    uvicorn.run("services.driver.main:app", host="0.0.0.0", port=PORT, ssl_certfile=cert, ssl_keyfile=key,
                log_level="warning")
