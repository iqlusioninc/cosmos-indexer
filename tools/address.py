"""Strict Bech32 account parsing for public Cosmos addresses."""
from storage import require

ALPHABET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"


def decode(address, hrp):
    prefix, sep, data = address.rpartition("1")
    require(sep and prefix == hrp and address.isascii() and address == address.lower()
            and 1 <= len(prefix) <= 50 and len(address) <= 90, "wrong signer network or encoding")
    require(all(33 <= ord(c) <= 126 for c in prefix), "nonprintable prefix")
    words = [ALPHABET.index(c) for c in data]
    checksum = polymod(prefix, words)
    require(checksum == 1, "invalid Bech32 checksum")
    bits = "".join(f"{i:05b}" for i in words[:-6])
    length, padding = divmod(len(bits), 8)
    require(length in (20, 32) and padding < 5 and not bits[length*8:].strip("0"),
            "invalid account length or padding")
    return int(bits[:length*8], 2).to_bytes(length, "big")


def encode(hrp, raw):
    require(len(raw) in (20,32), "invalid address length")
    bits = "".join(f"{n:08b}" for n in raw)
    bits += "0" * (-len(bits)%5)
    words=[int(bits[i:i+5],2) for i in range(0,len(bits),5)]
    residue=polymod(hrp,words+[0]*6)^1
    words += [(residue >> (i*5))&31 for i in reversed(range(6))]
    return hrp+"1"+"".join(ALPHABET[word] for word in words)


def polymod(prefix, words):
    checksum = 1
    for n in [ord(c) >> 5 for c in prefix] + [0] + [ord(c) & 31 for c in prefix] + words:
        top = checksum >> 25
        checksum = ((checksum & 0x1ffffff) << 5) ^ n
        for bit, poly in enumerate([0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3]):
            if (top >> bit) & 1:
                checksum ^= poly
    return checksum
