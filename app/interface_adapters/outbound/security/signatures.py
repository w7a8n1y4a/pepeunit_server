import base64
import binascii
import hashlib

from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PublicKey

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import NoAccessError, UserError


class MldsaIdentitySignature:
    PUBLIC_KEY_BYTES = 2592

    def canonical_key(self, public_key: str) -> tuple[str, str]:
        try:
            raw = base64.b64decode(public_key.strip(), validate=True)
            if len(raw) != self.PUBLIC_KEY_BYTES:
                raise ValueError
            MLDSA87PublicKey.from_public_bytes(raw)
        except (binascii.Error, ValueError, UnsupportedAlgorithm) as error:
            msg = "Public key is not correct"
            raise UserError(
                msg, code=ErrorCode.USER_PUBLIC_KEY_INVALID
            ) from error

        return base64.b64encode(raw).decode("ascii"), hashlib.sha256(
            raw
        ).hexdigest()

    def verify(self, public_key: str, data: str, signature: str) -> None:
        try:
            key = MLDSA87PublicKey.from_public_bytes(
                base64.b64decode(public_key, validate=True)
            )
            key.verify(
                base64.b64decode(signature, validate=True),
                data.encode("utf-8"),
            )
        except (
            InvalidSignature,
            ValueError,
            binascii.Error,
            UnsupportedAlgorithm,
        ) as error:
            msg = "Signature mismatched"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_SIGNATURE_MISMATCH
            ) from error
