"""
ws.py - A minimal implementation of the WebSocket protocol (RFC 6455).

WebSocket starts life as a normal HTTP request ("Upgrade: websocket"). After the
server answers "101 Switching Protocols", the same TCP connection carries
binary-framed messages in BOTH directions, with only 2-14 bytes of overhead per
message. That makes it ideal for chat: no repeated HTTP headers, true push.

Frame layout (what read_frame / encode_frame handle):

   byte 0 : FIN(1) RSV(3) opcode(4)       opcode 1=text 8=close 9=ping 10=pong
   byte 1 : MASK(1) payload-length(7)     126 -> next 2 bytes hold the length
                                           127 -> next 8 bytes hold the length
   [mask key: 4 bytes]                    only present for client->server frames
   payload                                 (XOR-ed with the mask key if masked)
"""
import asyncio
import base64
import hashlib

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"   # fixed constant from the RFC
OP_CONT, OP_TEXT, OP_BIN, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA
MAX_MESSAGE = 1 << 20  # refuse messages bigger than 1 MiB


class ProtocolError(Exception):
    pass


def accept_key(client_key):
    """Sec-WebSocket-Accept = base64(SHA1(client key + GUID)). Proves we speak WebSocket."""
    return base64.b64encode(hashlib.sha1((client_key + GUID).encode()).digest()).decode()


def apply_mask(data, mask):
    """XOR payload with the repeating 4-byte mask (the operation is its own inverse)."""
    n = len(data)
    if n == 0:
        return b""
    key = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(data, "big") ^ int.from_bytes(key, "big")).to_bytes(n, "big")


def encode_frame(opcode, payload=b"", mask_key=None):
    """Build one complete (unfragmented) frame. Servers send unmasked; clients must mask."""
    head = bytearray([0x80 | opcode])                 # FIN=1
    n = len(payload)
    mbit = 0x80 if mask_key else 0
    if n < 126:
        head.append(mbit | n)
    elif n < 65536:
        head.append(mbit | 126)
        head += n.to_bytes(2, "big")
    else:
        head.append(mbit | 127)
        head += n.to_bytes(8, "big")
    if mask_key:
        head += mask_key
        payload = apply_mask(payload, mask_key)
    return bytes(head) + payload


async def read_frame(reader):
    """
    Read the next message. Returns (opcode, payload).
    Fragmented data messages are reassembled; control frames (ping/pong/close)
    are returned immediately, even if they arrive in the middle of a fragmented message.
    Raises asyncio.IncompleteReadError when the peer closes the socket.
    """
    message = bytearray()
    message_op = None
    while True:
        b0, b1 = await reader.readexactly(2)
        fin, opcode = b0 & 0x80, b0 & 0x0F
        masked, length = b1 & 0x80, b1 & 0x7F
        if length == 126:
            length = int.from_bytes(await reader.readexactly(2), "big")
        elif length == 127:
            length = int.from_bytes(await reader.readexactly(8), "big")
        if length > MAX_MESSAGE:
            raise ProtocolError("frame too large")
        mask = await reader.readexactly(4) if masked else None
        payload = await reader.readexactly(length) if length else b""
        if mask:
            payload = apply_mask(payload, mask)
        if opcode >= 0x8:                     # control frame
            return opcode, payload
        if opcode != OP_CONT:
            message_op = opcode
        message += payload
        if len(message) > MAX_MESSAGE:
            raise ProtocolError("message too large")
        if fin:
            return message_op, bytes(message)


def handshake_response(client_key):
    return ("HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept_key(client_key)}\r\n\r\n").encode()
