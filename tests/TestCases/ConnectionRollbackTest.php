<?php

declare(strict_types=1);

namespace TestCases;

use Dibi\Event;
use Lsr\Caching\Cache;
use Lsr\Db\Connection;
use Lsr\Serializer\Mapper;
use Nette\Caching\Storages\DevNullStorage;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Serializer\Serializer;
use Throwable;

/**
 * The server can end a transaction on its own: a statement that commits implicitly (DDL in MySQL), or one that rolls
 * back by itself. The rollback that follows fails, and the connection must not keep counting that transaction.
 */
final class ConnectionRollbackTest extends TestCase
{
    public function test_a_failed_rollback_ends_the_transaction_level(): void {
        if ( ! extension_loaded('pdo_sqlite')) {
            self::markTestSkipped('The pdo_sqlite extension is required.');
        }
        $connection = $this->connection(['driver' => 'pdo', 'dsn' => 'sqlite::memory:']);
        $connection->query('CREATE TABLE items (id INTEGER PRIMARY KEY)');
        $connection->query('INSERT INTO items (id) VALUES (1)');
        $connection->begin();
        try {
            // SQLite rolls the whole transaction back itself
            $connection->query('INSERT OR ROLLBACK INTO items (id) VALUES (1)');
            self::fail('The duplicate must be refused.');
        } catch (Throwable) {
        }
        try {
            $connection->rollback();
            self::fail('There is no transaction left to roll back.');
        } catch (Throwable) {
        }

        $events = [];
        $connection->connection->onEvent[] = static function (Event $event) use (&$events): void {
            $events[] = $event->type;
        };
        $connection->begin();
        $connection->rollback();

        self::assertSame([Event::BEGIN, Event::ROLLBACK], $events);
    }

    #[Group('mysql-integration')]
    public function test_the_work_after_a_failed_rollback_is_still_rolled_back(): void {
        $port = getenv('LSR_DB_TEST_PORT');
        if ($port === false || $port === '' || ! extension_loaded('pdo_mysql')) {
            self::markTestSkipped('Set LSR_DB_TEST_PORT to an isolated MySQL integration server (needs pdo_mysql).');
        }
        $connection = $this->connection([
            'driver'   => 'pdo',
            'dsn'      => 'mysql:host=127.0.0.1;port=' . (int) $port . ';dbname=reconnect_test',
            'username' => 'root',
            'password' => '',
            'database' => 'reconnect_test',
        ]);
        $suffix = bin2hex(random_bytes(8));
        $table = 'lsr_rollback_' . $suffix;
        $connection->query('CREATE TABLE %n (id INT PRIMARY KEY) ENGINE=InnoDB', $table);
        try {
            $connection->begin();
            // DDL commits the transaction implicitly
            $connection->query('CREATE TABLE %n (id INT)', $table . '_ddl');
            try {
                $connection->rollback();
                self::fail('There is no transaction left to roll back.');
            } catch (Throwable) {
            }

            $connection->begin();
            $connection->query('INSERT INTO %n (id) VALUES (1)', $table);
            $connection->rollback();

            self::assertSame([], $connection->query('SELECT id FROM %n', $table)->fetchPairs());
        } finally {
            $connection->query('DROP TABLE IF EXISTS %n, %n', $table, $table . '_ddl');
            $connection->close();
        }
    }

    /**
     * @param array<string, mixed> $config
     */
    private function connection(array $config): Connection {
        return new Connection(
            new Cache(new DevNullStorage()),
            new Mapper(new Serializer([])),
            $config,
        );
    }
}
