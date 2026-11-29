import base64
import os

import pyaes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import CipherError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class AesGcmCipher:
    NONCE_BYTES = 12

    def __init__(
        self, key: str, runtime: InstanceConfiguration | None = None
    ) -> None:
        self.cipher = AESGCM(base64.b64decode(key))
        self.runtime = runtime

    def encrypt(self, value: str) -> str:
        if self.runtime is not None:
            limit = self.runtime.get().pu_instance_cipher_max_length
            if len(value) > limit:
                msg = f"The encryption content is {len(value)} long, although only <= {limit} is allowed"
                raise CipherError(msg, code=ErrorCode.CIPHER_CONTENT_TOO_LONG)

        nonce = os.urandom(self.NONCE_BYTES)
        cipher = self.cipher.encrypt(nonce, value.encode("utf-8"), None)
        return f"{base64.b64encode(nonce).decode()}.{base64.b64encode(cipher).decode()}"

    def decrypt(self, value: str) -> str:
        nonce, cipher = value.split(".")
        return self.cipher.decrypt(
            base64.b64decode(nonce), base64.b64decode(cipher), None
        ).decode("utf-8")


class AesCbcCipher:
    IV_BYTES = 16

    def __init__(self, key: str) -> None:
        self.key = base64.b64decode(key)

    def encrypt(self, value: str) -> str:
        iv = os.urandom(self.IV_BYTES)
        encryptor = pyaes.Encrypter(pyaes.AESModeOfOperationCBC(self.key, iv))
        data = encryptor.feed(value) + encryptor.feed()
        return f"{base64.b64encode(iv).decode()}.{base64.b64encode(data).decode()}"

    def decrypt(self, value: str) -> str:
        encoded_iv, encoded_cipher = value.split(".", maxsplit=1)
        iv = base64.b64decode(encoded_iv)
        cipher = base64.b64decode(encoded_cipher)
        decryptor = pyaes.Decrypter(pyaes.AESModeOfOperationCBC(self.key, iv))
        return (decryptor.feed(cipher) + decryptor.feed()).decode("utf-8")
