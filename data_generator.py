import logging
import os
import random
import sys
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from decimal import Decimal
from pathlib import Path
from threading import Event

import psycopg
from dotenv import load_dotenv
from psycopg.connection import Connection


logger = logging.getLogger(__name__)
TRADE_INTERVAL = 2
TICK_INTERVAL = 1


class TradeInterrupted(Exception):
    """Stop the current trade step and roll back its transaction."""


def wait_for_trade_step(stop: Event):
    if stop.wait(TRADE_INTERVAL):
        raise TradeInterrupted


def random_split(n):
    result = []

    while n > 0:
        x = random.randint(1, n)
        result.append(x)
        n -= x

    return result


def insert_trades(connection: Connection, stop: Event):
    account = random.choice(("100001", "100002", "100003"))
    symbol = random.choice(("AAPL", "MSFT", "NVDA", "TSLA"))
    position_side, open_side, close_side = random.choice((("LONG", "BUY", "SELL"), ("SHORT", "SELL", "BUY")))
    open_volume = random.randint(10, 100)
    open_price = Decimal(random.randint(5000, 50000)).scaleb(-2)

    with connection.transaction():

        # Order requested
        open_order_id, = connection.execute("""
        INSERT INTO orders (account_number, symbol, side, volume, request_price)
        VALUES 
        (%s, %s, %s, %s, %s) RETURNING order_id
        """, (account, symbol, open_side, open_volume, open_price)).fetchone()

        wait_for_trade_step(stop)

        # Order executed, position opened
        position_id, = connection.execute("""
        INSERT INTO position (account_number, symbol, side, init_volume, volume, open_price)
        VALUES 
        (%s, %s, %s, %s, %s, %s) RETURNING position_id
        """, (account, symbol, position_side, open_volume, open_volume, open_price)).fetchone()

        # execute deal
        connection.execute("""
        INSERT INTO deal (account_number, order_id, position_id)
        VALUES 
        (%s, %s, %s)
        """, (account, open_order_id, position_id))

        # update position id in open order
        connection.execute("""
        UPDATE orders 
        SET position_id = %s
        WHERE order_id = %s
        """, (position_id, open_order_id))

        wait_for_trade_step(stop)

    # close position by batch
    volume_batch = random_split(open_volume)
    current_price = open_price
    for volume in volume_batch:
        price_improvement = Decimal(random.randint(10, 100)).scaleb(-2)
        price_improvement = price_improvement if position_side == "LONG" else price_improvement * -1
        current_price = current_price + price_improvement
        
        with connection.transaction():
            # Order requested
            order_id, = connection.execute("""
            INSERT INTO orders (account_number, position_id, symbol, side, volume, request_price)
            VALUES 
            (%s, %s, %s, %s, %s, %s) RETURNING order_id
            """, (account, position_id,  symbol, close_side, volume, current_price)).fetchone()

            wait_for_trade_step(stop)
            
            # execute deal
            profit = abs(current_price - open_price) * volume
            connection.execute("""
            INSERT INTO deal (account_number, order_id, position_id, profit)
            VALUES 
            (%s, %s, %s, %s)
            """, (account, order_id, position_id, profit))

            # update volume
            connection.execute("""
            UPDATE position 
            SET volume = volume - %s
            WHERE position_id= %s
            """, (volume, position_id))

            wait_for_trade_step(stop)

    # close position
    with connection.transaction():
        connection.execute("""
        UPDATE position 
        SET close_time = CURRENT_TIMESTAMP
        WHERE position_id= %s
        """, (position_id,))

    return position_id


def upsert_tick_price(connection: Connection, stop: Event):
    while not stop.is_set():
        with connection.transaction():
            for symbol in ["AAPL", "MSFT", "NVDA", "TSLA"]:
                last_price = connection.execute("""
                SELECT bid FROM tick_price WHERE symbol = %s ORDER BY tick_time DESC LIMIT 1;
                """, (symbol,)).fetchone()

                if last_price is None:
                    last_bid = Decimal(random.randint(5000, 50000)).scaleb(-2)
                else:
                    last_bid = last_price[0]

                new_bid = Decimal(last_bid * random.randint(90, 110)).scaleb(-2)
                new_ask = Decimal(new_bid * random.randint(102, 105)).scaleb(-2)

                connection.execute("""
                INSERT INTO tick_price (symbol, tick_time, bid, ask)
                VALUES (%s, CURRENT_TIMESTAMP, %s, %s)
                """, (symbol, new_bid, new_ask))

        stop.wait(TICK_INTERVAL)


def generate_trades(connection: Connection, stop: Event):
    try:
        while not stop.is_set():
            position_id = insert_trades(connection, stop)
            logger.info("Generated trades for position_id = %s", position_id)
            stop.wait(TRADE_INTERVAL)
    except TradeInterrupted:
        return


def run_worker(dsn, stop: Event, generate):
    with psycopg.connect(dsn, autocommit=True) as connection:
        generate(connection, stop)


def main():
    load_dotenv(Path(__file__).resolve().with_name(".env"))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", stream=sys.stdout)
    dsn = os.environ["SOURCE_DB_URL"]
    stop = Event()
    with ThreadPoolExecutor(max_workers=2) as executor:
        try:
            trades = executor.submit(run_worker, dsn, stop, generate_trades)
            ticks = executor.submit(run_worker, dsn, stop, upsert_tick_price)
            completed, _ = wait((trades, ticks), return_when=FIRST_COMPLETED)
            for worker in completed:
                worker.result()
        except KeyboardInterrupt:
            logger.info("Trading data generator stopped")
        finally:
            stop.set()


if __name__ == "__main__":
    main()
