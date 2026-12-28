<?php

namespace Tests\Unit;

use Closure;
use PDOException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Support\EngineError;
use Throwable;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\MariaDB;
use Utopia\Database\Adapter\MySQL;
use Utopia\Database\Adapter\Pool;
use Utopia\Database\Adapter\Postgres;
use Utopia\Database\Database;
use Utopia\Database\Exception\Unconfirmed as UnconfirmedException;
use Utopia\Database\PDO;
use Utopia\Database\Validator\Authorization;
use Utopia\Pools\Adapter\Stack;
use Utopia\Pools\Pool as UtopiaPool;

/**
 * A commit whose result is unknown is reported instead of repeated.
 */
final class UnconfirmedCommitTest extends TestCase
{
    private const string MESSAGE = 'Failed to commit transaction: the commit could not be confirmed';

    /**
     * @return array<string, array{Closure(\PDO|PDO): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'MariaDB' => [static fn (\PDO|PDO $pdo): Adapter => new MariaDB($pdo)],
            'MySQL' => [static fn (\PDO|PDO $pdo): Adapter => new MySQL($pdo)],
            'Postgres' => [static fn (\PDO|PDO $pdo): Adapter => new Postgres($pdo)],
        ];
    }

    /**
     * @return array<string, array{Throwable|null}>
     */
    public static function unknownResults(): array
    {
        return [
            'lost connection' => [EngineError::create('HY000', 2013, 'SQLSTATE[HY000]: General error: 2013 Lost connection to MySQL server during query')],
            'connection failure' => [EngineError::create('08006', 7, 'SQLSTATE[08006]: Connection failure: 7 server closed the connection unexpectedly')],
            'session ended by the server' => [EngineError::create('57P01', 7, 'SQLSTATE[57P01]: Admin shutdown: 7 terminating connection')],
            'statement completion unknown' => [EngineError::create('40003', 7, 'SQLSTATE[40003]: Statement completion unknown')],
            'reconnected without the transaction' => [new PDOException('There is no active transaction')],
            'failure outside the driver' => [new \RuntimeException('Socket closed')],
            'no result' => [null],
        ];
    }

    /**
     * @return array<string, array{PDOException}>
     */
    public static function rollbacks(): array
    {
        return [
            'deadlock' => [EngineError::create('40001', 1213, 'SQLSTATE[40001]: Serialization failure: 1213 Deadlock found when trying to get lock')],
            'deadlock on PostgreSQL' => [EngineError::create('40P01', 7, 'SQLSTATE[40P01]: Deadlock detected: 7 ERROR:  deadlock detected')],
            'serialization failure' => [EngineError::create('40001', 7, 'SQLSTATE[40001]: Serialization failure: 7 ERROR:  could not serialize access')],
        ];
    }

    #[DataProvider('unknownResults')]
    public function testACommitWhoseResultIsUnknownIsReportedAndNotRepeated(?Throwable $failure): void
    {
        foreach (self::adapters() as $name => [$create]) {
            $connection = $this->connection([$failure]);
            $adapter = $create($connection);
            [$error, $attempts] = $this->attempt($adapter);

            $this->assertInstanceOf(UnconfirmedException::class, $error, $name);
            $this->assertSame(self::MESSAGE, $error->getMessage(), $name);
            $this->assertSame($failure, $error->getPrevious(), $name);
            $this->assertSame(1, $attempts, $name);
            $this->assertSame(1, $connection->commits, $name);
            $this->assertFalse($adapter->inTransaction(), $name);

            [$error, $attempts] = $this->attempt($adapter);
            $this->assertNull($error, "{$name}: the next transaction commits");
            $this->assertSame(1, $attempts, $name);
        }
    }

    #[DataProvider('rollbacks')]
    public function testACommitTheEngineRolledBackRunsAgain(PDOException $failure): void
    {
        foreach (self::adapters() as $name => [$create]) {
            $connection = $this->connection([$failure]);
            $adapter = $create($connection);
            [$error, $attempts] = $this->attempt($adapter);

            $this->assertNull($error, $name);
            $this->assertSame(2, $attempts, $name);
            $this->assertSame(2, $connection->commits, $name);
            $this->assertFalse($adapter->inTransaction(), $name);
        }
    }

    /**
     * The connection was lost before the commit, so its wrapper refuses the commit without sending it.
     *
     * @param  Closure(\PDO|PDO): Adapter  $create
     */
    #[DataProvider('adapters')]
    public function testACommitThatWasNeverSentRunsAgain(Closure $create): void
    {
        $lost = $this->connection([]);
        $lost->executions = [EngineError::create('HY000', 2006, 'SQLSTATE[HY000]: General error: 2006 MySQL server has gone away')];
        $next = $this->connection([]);
        $pdo = $this->wrapper($lost, $next);
        $adapter = $create($pdo);
        $attempts = 0;

        $adapter->withTransaction(function () use ($pdo, &$attempts): void {
            $attempts++;
            if ($attempts === 1) {
                try {
                    $pdo->exec('INSERT INTO items VALUES (1)');
                    $this->fail('The connection is lost');
                } catch (PDOException) {
                    $this->assertTrue($pdo->hasLostTransaction());
                }
            }
        });

        $this->assertSame(2, $attempts);
        $this->assertSame(0, $lost->commits);
        $this->assertSame(1, $next->commits);
        $this->assertFalse($pdo->hasLostTransaction());
    }

    /**
     * @param  Closure(\PDO|PDO): Adapter  $create
     */
    #[DataProvider('adapters')]
    public function testAConnectionLostByTheCommitServesTheNextTransaction(Closure $create): void
    {
        $lost = $this->connection([EngineError::create('HY000', 2013, 'SQLSTATE[HY000]: General error: 2013 Lost connection to MySQL server during query')]);
        $next = $this->connection([]);
        $adapter = $create($this->wrapper($lost, $next));

        [$error, $attempts] = $this->attempt($adapter);
        $this->assertInstanceOf(UnconfirmedException::class, $error);
        $this->assertSame(1, $attempts);
        $this->assertSame(0, $next->commits);

        [$error] = $this->attempt($adapter);
        $this->assertNull($error);
        $this->assertSame(1, $next->commits);
    }

    public function testEveryEntryPointReportsAnUnknownCommitResultOnce(): void
    {
        $entries = [
            'pool' => static function (MariaDB $adapter): Adapter {
                $pool = new Pool(new UtopiaPool(new Stack(), 'unconfirmed-commit', 1, static fn (): MariaDB => $adapter, timeout: 0.0));
                $pool->setAuthorization(new Authorization());

                return $pool;
            },
            'database' => static fn (MariaDB $adapter): Database => new Database($adapter, new Cache(new None())),
        ];

        foreach ($entries as $name => $create) {
            $connection = $this->connection(self::unknownResults()['lost connection']);
            [$error, $attempts] = $this->attempt($create(new MariaDB($connection)));

            $this->assertInstanceOf(UnconfirmedException::class, $error, $name);
            $this->assertSame(1, $attempts, $name);
            $this->assertSame(1, $connection->commits, $name);
        }
    }

    public function testANestedCallLeavesTheReportToTheOutermostCommit(): void
    {
        $connection = $this->connection(self::unknownResults()['lost connection']);
        $adapter = new MariaDB($connection);
        $nested = 0;

        $error = null;
        try {
            $adapter->withTransaction(function () use ($adapter, &$nested): void {
                $adapter->withTransaction(function () use (&$nested): void {
                    $nested++;
                });
            });
        } catch (Throwable $thrown) {
            $error = $thrown;
        }

        $this->assertInstanceOf(UnconfirmedException::class, $error);
        $this->assertSame(1, $nested);
        $this->assertFalse($adapter->inTransaction());
    }

    /**
     * @return array{Throwable|null, int} The failure, and how often the callback ran
     */
    private function attempt(Adapter|Database $target): array
    {
        $attempts = 0;
        try {
            $target->withTransaction(function () use (&$attempts): void {
                $attempts++;
            });
        } catch (Throwable $error) {
            return [$error, $attempts];
        }

        return [null, $attempts];
    }

    /**
     * A driver connection that ends each commit with the next of the given results, null for a commit that returns
     * false, and then commits.
     *
     * @param  list<Throwable|null>  $results
     */
    private function connection(array $results): CommitResultConnection
    {
        return new CommitResultConnection($results);
    }

    private function wrapper(\PDO $connection, \PDO $next): PDO
    {
        return new class ($connection, $next) extends PDO {
            public function __construct(\PDO $connection, private readonly \PDO $next)
            {
                $this->pdo = $connection;
            }

            #[\Override]
            public function reconnect(): void
            {
                $this->pdo = $this->next;
            }
        };
    }
}
