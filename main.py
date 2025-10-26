import sqlite3
import time
import logging
import asyncio
import socket

import mcstatus

database = None

class LogTypes:
    BOOT = 1
    STOP = 2

class PresenceType:
    JOINED = 1
    LEFT = 2

def get_db():
    global database
    if not database:
        database = sqlite3.connect("players.db")
    return database

def setup_database():
    db = get_db()
    c = db.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS servers (id INTEGER PRIMARY KEY, hostname VARCHAR, port INTEGER);")
    c.execute("CREATE TABLE IF NOT EXISTS players (id VARCHAR PRIMARY KEY NOT NULL, name VARCHAR);")
    c.execute("""CREATE TABLE IF NOT EXISTS presence (
    id INTEGER PRIMARY KEY,
    server_id INTEGER,
    player_id VARCHAR,
    type INTEGER,
    time INTEGER,
    FOREIGN KEY(server_id) REFERENCES servers(id),
    FOREIGN KEY(player_id) REFERENCES players(id)
);""")
    c.execute("CREATE TABLE IF NOT EXISTS bot_log (id INTEGER PRIMARY KEY, type INTEGER, time INTEGER);")
    c.execute("INSERT INTO bot_log (type, time) VALUES (?, ?)", (LogTypes.BOOT, int(time.time())))
    c.close()
    db.commit()

def close_db():
    global database
    try:
        db = get_db()
        db.execute("INSERT INTO bot_log (type, time) VALUES (?, ?)", (LogTypes.STOP, int(time.time())))
        db.commit()
    except Exception as e:
        logging.error("Failed to save stop time in database", exc_info=e)
    if database:
        database.commit()
        database.close()

players_name_set = set()

def set_player_name(uuid: str, name: str):
    if uuid not in players_name_set:
        db = get_db()
        c = db.cursor()
        rowcount = c.execute("UPDATE players SET name=? WHERE id=?;", (name, uuid)).rowcount
        if rowcount == 0:
            c.execute("INSERT INTO players (id, name) VALUES (?, ?)", (uuid, name))
        c.close()
        players_name_set.add(uuid)

async def routine(server_id: int, hostname: str, port: int):
    logging.info(f"Starting routine for server {hostname}")
    server = mcstatus.JavaServer(hostname, port)
    db = get_db()
    players = set()
    while True:
        logging.debug("Refreshing %s", hostname)
        joined = set()
        left = set()
        try:
            status = await server.async_status()
            if status.players.sample is not None:
                current_players = status.players.sample
                for player in current_players:
                    set_player_name(player.uuid, player.name)
                    if player.uuid not in players:
                        logging.info("%s - %s joined the game", hostname, player.uuid)
                        joined.add(player.uuid)
                current_players_id = {player.uuid for player in current_players}
                for player in players:
                    if player not in current_players_id:
                        logging.info("%s - %s left the game", hostname, player)
                        left.add(player)
                players = current_players_id
            else:
                left = players
                players = set()
        except (socket.gaierror, ConnectionRefusedError, TimeoutError, BrokenPipeError, OSError, ConnectionResetError, asyncio.exceptions.TimeoutError):
            left = players
            players = set()
        c = db.cursor()
        c.executemany("INSERT INTO presence (server_id, player_id, type, time) VALUES (?, ?, ?, ?)", ((server_id, uuid, PresenceType.JOINED, int(time.time())) for uuid in joined))
        c.executemany("INSERT INTO presence (server_id, player_id, type, time) VALUES (?, ?, ?, ?)", ((server_id, uuid, PresenceType.LEFT, int(time.time())) for uuid in left))
        c.close()
        db.commit()

        await asyncio.sleep(5)


if __name__ == "__main__":
    setup_database()
    logging.getLogger().setLevel(logging.DEBUG)

    try:
        db = get_db()
        servers = db.execute("SELECT id, hostname, port FROM servers;").fetchall()
        routines = (
            routine(id, hostname, port)
            for id, hostname, port in servers
        )
        async def main():
            await asyncio.gather(*routines)
        asyncio.run(main())
    except Exception as e:
        close_db()
        raise e
    close_db()
