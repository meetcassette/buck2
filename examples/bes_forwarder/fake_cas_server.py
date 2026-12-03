# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is dual-licensed under either the MIT license found in the
# LICENSE-MIT file in the root directory of this source tree or the Apache
# License, Version 2.0 found in the LICENSE-APACHE file in the root directory
# of this source tree. You may select, at your option, one of the
# above-listed licenses.

"""A content-addressable store that takes ByteStream writes over TLS only, and records them.

It makes a certificate authority, writes it to `--ca`, and serves with a certificate that
authority signed for `localhost`, so only a client that trusts `--ca` reaches it. Each finished
`Write` becomes one JSON line in the record file: the resource name, the bytes written, the first
two bytes in hex, and the request headers whose names start with `x-`.

The stubs come from `grpc_tools.protoc` over `google/bytestream/bytestream.proto`; `--stubs`
names the directory they were generated into.
"""

import argparse
import datetime
import json
import os
import sys
import threading
import time
from concurrent import futures

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID


def certificates() -> tuple:
    """A certificate authority's PEM, and a key and certificate it signed for `localhost`."""
    now = datetime.datetime.now(datetime.timezone.utc)
    validity = (now - datetime.timedelta(days=1), now + datetime.timedelta(days=1))

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "fake CAS check CA")])
    ca = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(validity[0])
        .not_valid_after(validity[1])
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .sign(ca_key, hashes.SHA256())
    )

    key = ec.generate_private_key(ec.SECP256R1())
    leaf = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(ca_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(validity[0])
        .not_valid_after(validity[1])
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False
        )
        .add_extension(
            x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    pem = lambda cert: cert.public_bytes(serialization.Encoding.PEM)  # noqa: E731
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    return pem(ca), key_pem, pem(leaf)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stubs", required=True)
    parser.add_argument("--record", required=True)
    parser.add_argument("--port-file", required=True)
    parser.add_argument("--ca", required=True, help="where to write the authority's PEM")
    args = parser.parse_args()

    sys.path.insert(0, args.stubs)
    import grpc
    from google.bytestream import bytestream_pb2, bytestream_pb2_grpc

    lock = threading.Lock()
    record = open(args.record, "a", buffering=1)

    class Store(bytestream_pb2_grpc.ByteStreamServicer):
        def Write(self, request_iterator, context):
            headers = {
                key: value
                for key, value in context.invocation_metadata()
                if key.startswith("x-")
            }
            resource_name = ""
            data = b""
            for request in request_iterator:
                resource_name = resource_name or request.resource_name
                data += request.data
            entry = {
                "time": time.time(),
                "resource_name": resource_name,
                "bytes": len(data),
                "head": data[:2].hex(),
                "headers": headers,
            }
            with lock:
                record.write(json.dumps(entry, sort_keys=True) + "\n")
            return bytestream_pb2.WriteResponse(committed_size=len(data))

    ca_pem, key_pem, cert_pem = certificates()
    with open(args.ca + ".tmp", "wb") as f:
        f.write(ca_pem)
    os.replace(args.ca + ".tmp", args.ca)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    bytestream_pb2_grpc.add_ByteStreamServicer_to_server(Store(), server)
    port = server.add_secure_port(
        "localhost:0", grpc.ssl_server_credentials([(key_pem, cert_pem)])
    )
    server.start()
    with open(args.port_file + ".tmp", "w") as f:
        f.write(str(port))
    os.replace(args.port_file + ".tmp", args.port_file)
    server.wait_for_termination()


if __name__ == "__main__":
    main()
