"""Forward local TLS unchanged into the isolated SEMOSS network."""

import asyncio
import logging


async def copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while data := await asyncio.wait_for(reader.read(65536), timeout=120):
        writer.write(data)
        await writer.drain()
    if writer.can_write_eof():
        writer.write_eof()


async def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    upstream = None
    try:
        target, upstream = await asyncio.wait_for(asyncio.open_connection("semoss", 8443), 5)
        async with asyncio.TaskGroup() as group:
            group.create_task(copy(reader, upstream))
            group.create_task(copy(target, writer))
    except* (OSError, TimeoutError):
        logging.warning("Local TLS connection closed or upstream unavailable")
    finally:
        writer.close()
        if upstream is not None:
            upstream.close()


async def main() -> None:
    server = await asyncio.start_server(accept, "0.0.0.0", 8443, limit=65536)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
