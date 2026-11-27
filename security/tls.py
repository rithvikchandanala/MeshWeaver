
"""
MeshWeaver - TLS Security Module

Features:
1. TLS encryption
2. Secure client connections
3. Secure server connections
4. Certificate loading
5. Certificate verification
6. TLS configuration and information

Uses Python standard-library modules only.
"""

import ssl
import socket
import logging
import os


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaverTLS")


# --------------------------------------------------
# TLS MANAGER
# --------------------------------------------------

class TLSManager:
    """
    Manages TLS encryption and secure socket connections.

    Certificates must be provided by the user.
    This module does not generate or distribute certificates.
    """

    def __init__(
        self,
        cert_file=None,
        key_file=None,
        ca_file=None,
        minimum_version=ssl.TLSVersion.TLSv1_2
    ):

        self.cert_file = cert_file
        self.key_file = key_file
        self.ca_file = ca_file
        self.minimum_version = minimum_version

        self.server_context = None
        self.client_context = None

        self.initialized = False

    # --------------------------------------------------
    # VALIDATE CERTIFICATES
    # --------------------------------------------------

    def validate_certificates(self):
        """Check whether configured certificate files exist."""

        if not self.cert_file:
            raise ValueError("Server certificate file is required")

        if not self.key_file:
            raise ValueError("Private key file is required")

        if not os.path.isfile(self.cert_file):
            raise FileNotFoundError(
                f"Certificate not found: {self.cert_file}"
            )

        if not os.path.isfile(self.key_file):
            raise FileNotFoundError(
                f"Private key not found: {self.key_file}"
            )

        if self.ca_file and not os.path.isfile(self.ca_file):
            raise FileNotFoundError(
                f"CA certificate not found: {self.ca_file}"
            )

        return True

    # --------------------------------------------------
    # CREATE SERVER TLS CONTEXT
    # --------------------------------------------------

    def create_server_context(self, require_client_certificate=False):
        """
        Create a TLS context for a server.

        When require_client_certificate is True, clients must
        present a certificate signed by the configured CA.
        """

        self.validate_certificates()

        if require_client_certificate and not self.ca_file:
            raise ValueError(
                "A CA certificate is required for mutual TLS"
            )

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

        context.minimum_version = self.minimum_version

        context.load_cert_chain(
            certfile=self.cert_file,
            keyfile=self.key_file
        )

        if require_client_certificate:

            context.load_verify_locations(
                cafile=self.ca_file
            )

            context.verify_mode = ssl.CERT_REQUIRED

        self.server_context = context

        logger.info("Server TLS context created")

        return context

    # --------------------------------------------------
    # CREATE CLIENT TLS CONTEXT
    # --------------------------------------------------

    def create_client_context(self):
        """Create a certificate-verifying client context."""

        if self.ca_file:

            context = ssl.create_default_context(
                ssl.Purpose.SERVER_AUTH,
                cafile=self.ca_file
            )

        else:

            context = ssl.create_default_context(
                ssl.Purpose.SERVER_AUTH
            )

        context.minimum_version = self.minimum_version

        self.client_context = context

        logger.info("Client TLS context created")

        return context

    # --------------------------------------------------
    # CREATE SECURE SERVER SOCKET
    # --------------------------------------------------

    def create_secure_server_socket(
        self,
        host="127.0.0.1",
        port=8766,
        backlog=5,
        require_client_certificate=False
    ):
        """Create a listening TCP socket with TLS."""

        context = self.create_server_context(
            require_client_certificate=require_client_certificate
        )

        server_socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM
        )

        server_socket.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1
        )

        try:

            server_socket.bind((host, port))
            server_socket.listen(backlog)

            secure_server = context.wrap_socket(
                server_socket,
                server_side=True
            )

            logger.info(
                "Secure TLS server listening on %s:%s",
                host,
                port
            )

            return secure_server

        except Exception:

            server_socket.close()
            raise

    # --------------------------------------------------
    # CREATE SECURE CLIENT CONNECTION
    # --------------------------------------------------

    def create_secure_client(
        self,
        host,
        port=8766,
        timeout=10
    ):
        """Connect to a TLS server and verify its certificate."""

        context = self.create_client_context()

        raw_socket = socket.create_connection(
            (host, port),
            timeout=timeout
        )

        try:

            secure_socket = context.wrap_socket(
                raw_socket,
                server_hostname=host
            )

            logger.info(
                "Secure TLS connection established with %s:%s",
                host,
                port
            )

            return secure_socket

        except Exception:

            raw_socket.close()
            raise

    # --------------------------------------------------
    # TLS INFORMATION
    # --------------------------------------------------

    @staticmethod
    def get_tls_information(secure_socket):
        """Get TLS connection details."""

        if not isinstance(secure_socket, ssl.SSLSocket):
            raise TypeError("Expected an SSL socket")

        return {
            "tls_version": secure_socket.version(),
            "cipher": secure_socket.cipher(),
            "peer_certificate": secure_socket.getpeercert()
        }

    # --------------------------------------------------
    # CLOSE SECURE CONNECTION
    # --------------------------------------------------

    @staticmethod
    def close_connection(secure_socket):
        """Close a secure socket."""

        if secure_socket:

            try:
                secure_socket.shutdown(socket.SHUT_RDWR)

            except OSError:
                pass

            finally:
                secure_socket.close()

            logger.info("Secure connection closed")


# --------------------------------------------------
# TLS SERVER DEMO
# --------------------------------------------------

def run_tls_server(cert_file, key_file, ca_file=None):

    manager = TLSManager(
        cert_file=cert_file,
        key_file=key_file,
        ca_file=ca_file
    )

    server = manager.create_secure_server_socket(
        host="127.0.0.1",
        port=8766
    )

    print("MeshWeaver TLS server started on port 8766")

    try:

        while True:

            connection, address = server.accept()

            print("Secure client connected:", address)

            try:

                data = connection.recv(4096)

                if data:

                    print("Received:", data.decode("utf-8", errors="replace"))

                    connection.sendall(
                        b"MeshWeaver secure response"
                    )

            finally:

                manager.close_connection(connection)

    except KeyboardInterrupt:

        print("\nTLS server stopped")

    finally:

        server.close()


# --------------------------------------------------
# PROGRAM ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    print("\n===== MeshWeaver TLS Security Module =====")

    print("TLS version supported:", ssl.OPENSSL_VERSION)

    print("\nTLS module loaded successfully.")

    print(
        "\nTo start the secure server, provide a valid "
        "certificate and private key."
    )
