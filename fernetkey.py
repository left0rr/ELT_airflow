#Fernet Key for encryption and decryption of data

from cryptography.fernet import Fernet

fernet_key = Fernet.generate_key()
print("Fernet Key:", fernet_key.decode())