"""Loopback-only read fixtures for the collector integration tests."""
import asyncio
import struct
from asyncua import Server, ua
from snap7.server import Server as PLC
from snap7.type import SrvArea


async def main():
    plc = PLC()
    data = bytearray(128)
    struct.pack_into('>hfB', data, 0, -123, 25.25, 0b00001000)
    data[8:15] = b'\x14\x05hello'
    plc.register_area(SrvArea.DB, 1, data, read_only=True)
    plc.register_area(SrvArea.MK, 0, bytearray.fromhex('01 00 ff ff'), read_only=True)
    server = Server()
    await server.init()
    server.set_endpoint('opc.tcp://127.0.0.1:14840/collector/')
    server.set_security_policy([ua.SecurityPolicyType.NoSecurity])
    server.set_identity_tokens([ua.AnonymousIdentityToken])
    ns = await server.register_namespace('urn:collector:test')
    for node, name, value in [('temp', 'Temperature', 25.25), ('run', 'Running', True), (42, 'Line', 'line A')]:
        await server.nodes.objects.add_variable(ua.NodeId(node, ns), name, value)
    plc.start_to('127.0.0.1', 11102)
    try:
        async with server:
            print('Fixtures ready. OPC UA namespace', ns, flush=True)
            await asyncio.Event().wait()
    finally:
        plc.stop()


if __name__ == '__main__':
    asyncio.run(main())
