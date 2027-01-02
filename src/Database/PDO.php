<?php

namespace Utopia\Database;

use Exception;
use InvalidArgumentException;
use PDO as PhpPDO;
use Pdo\Sqlite as PdoSqlite;
use PDOException;
use PDOStatement as PhpPDOStatement;
use Throwable;
use Utopia\Console;

/**
 * A PDO wrapper that forwards method calls to the internal PDO instance.
 *
 * @mixin PhpPDO
 *
 * @method int|false exec(string $statement)
 * @method bool beginTransaction()
 * @method bool commit()
 * @method bool rollBack()
 * @method bool inTransaction()
 * @method string|false quote(string $string, int $type = PhpPDO::PARAM_STR)
 * @method mixed getAttribute(int $attribute)
 * @method string|false lastInsertId(?string $name = null)
 * @method \PDOStatement|false query(string $query, ?int $fetchMode = null, mixed ...$fetchModeArgs)
 */
class PDO
{
    protected PhpPDO $pdo;

    /**
     * Methods that send a statement, lowercased as PHP compares method names.
     */
    private const array STATEMENTS = ['begintransaction', 'commit', 'exec', 'query'];

    private const string ROLLBACK = 'ROLLBACK';

    private const string SQLITE = 'sqlite';

    private ?string $hostname = null;

    /**
     * The lost connection that dropped the caller's open transaction, while the caller has
     * not rolled it back yet. Until then every statement is refused, so none of them runs
     * in autocommit on the new connection; each refusal carries it as its previous error.
     * A rollBack() that finds the connection lost has ended the transaction, so it sets none.
     */
    private ?Throwable $lostTransaction = null;

    /**
     * Whether the connection is lost and a reconnect has not replaced it yet. Its own
     * transaction state is not read meanwhile: pdo_pgsql reports a transaction on a lost
     * connection whether the caller held one or not.
     */
    private bool $lost = false;

    /**
     * Statements that set session state, keyed by the setting each one sets.
     *
     * @var array<string, string>
     */
    private array $session = [];

    /**
     * Attributes set after connecting, replayed on every connection a reconnect opens.
     *
     * @var array<int, mixed>
     */
    private array $attributes = [];

    /**
     * Create a new PDO wrapper instance.
     *
     * @param string $dsn The Data Source Name
     * @param string|null $username The database username
     * @param string|null $password The database password
     * @param  array<mixed>  $config PDO driver options
     */
    public function __construct(
        protected string $dsn,
        protected ?string $username,
        protected ?string $password,
        protected array $config = []
    ) {
        $this->config[PhpPDO::ATTR_ERRMODE] ??= PhpPDO::ERRMODE_EXCEPTION;

        $this->pdo = $this->connect();
    }

    /**
     * Prepare a statement that can re-prepare itself after connection recovery.
     *
     * @param  array<mixed>  $options
     * @throws Throwable
     */
    public function prepare(string $query, array $options = []): PDOStatement
    {
        return new PDOStatement($this, $this->prepareNative($query, $options), $query, $options);
    }

    /**
     * Prepare a raw \PDOStatement on the underlying connection, reconnecting
     * once if a stale connection surfaces during prepare. Used by
     * {@see PDOStatement} to re-prepare after a reconnect without re-wrapping.
     *
     * Under emulated prepares this never reaches the server (so the loss
     * surfaces at execution time instead and is recovered by {@see PDOStatement});
     * with native prepares the server is contacted here, so a lost connection
     * outside a transaction is reconnected and retried, matching __call().
     *
     * @param  array<mixed>  $options
     * @throws Throwable
     */
    public function prepareNative(string $query, array $options = []): PhpPDOStatement
    {
        $this->guard($query);

        $inTransaction = $this->inTransaction();

        try {
            $statement = $this->pdo->prepare($query, $options);
        } catch (Throwable $e) {
            if (!Connection::hasError($e) || $inTransaction) {
                throw $e;
            }

            $this->reconnect();
            $statement = $this->pdo->prepare($query, $options);
        }

        if ($statement === false) {
            throw new PDOException("Failed to prepare statement: {$query}");
        }

        return $statement;
    }

    /**
     * @param  array<mixed>  $args
     * @throws Throwable
     */
    public function __call(string $method, array $args): mixed
    {
        if ($this->lostTransaction !== null && \strcasecmp($method, 'rollBack') === 0) {
            $this->lostTransaction = null;

            return true;
        }

        if (\in_array(\strtolower($method), self::STATEMENTS, true)) {
            $statement = $args[0] ?? null;
            $this->guard(\is_string($statement) ? $statement : $method);
        }

        // Read before the call: a lost connection reports a transaction afterwards
        // (pdo_pgsql reads libpq's unknown status as one), so the call would never be retried.
        $inTransaction = $this->inTransaction();

        try {
            return $this->pdo->{$method}(...$args);
        } catch (Throwable $e) {
            if (Connection::hasError($e)) {
                Console::warning('[Database] '.$e->getMessage());
                Console::warning('[Database] Lost connection detected. Reconnecting...');

                if (! $inTransaction) {
                    $this->reconnect();

                    return $this->pdo->{$method}(...$args);
                }

                // Set before replacing the connection, so a reconnect that fails still
                // refuses the caller's next statement.
                if (\strcasecmp($method, 'rollBack') !== 0) {
                    $this->lostTransaction = $e;
                }

                $this->replace();
            }

            throw $e;
        }
    }

    /**
     * Set an attribute on the connection and on every connection a reconnect opens.
     */
    public function setAttribute(int $attribute, mixed $value): bool
    {
        if (! $this->pdo->setAttribute($attribute, $value)) {
            return false;
        }

        $this->attributes[$attribute] = $value;

        return true;
    }

    /**
     * Run a statement that sets session state and replay it on every connection a
     * reconnect opens, before a call that lost the old connection is retried. A later
     * statement for the same setting replaces the earlier one.
     *
     * @throws Throwable
     */
    public function configure(string $setting, string $statement): void
    {
        if ($this->exec($statement) === false) {
            throw new PDOException("Failed to configure session: {$statement}");
        }

        $this->session[$setting] = $statement;
    }

    /**
     * Create a new connection to the database with the attributes set after connecting
     * and the configured session.
     *
     * It replaces the current connection only once both are replayed: after a failed
     * replay the lost connection stays, so the next call reconnects again instead of
     * running without them.
     *
     * @throws Throwable
     */
    public function reconnect(): void
    {
        $this->replace();
        $this->lostTransaction = null;
    }

    /**
     * @throws Throwable
     */
    private function replace(): void
    {
        $this->lost = true;

        $pdo = $this->connect();

        foreach ($this->attributes as $attribute => $value) {
            if (! $pdo->setAttribute($attribute, $value)) {
                throw new PDOException("Failed to restore attribute {$attribute}");
            }
        }

        foreach ($this->session as $statement) {
            if ($pdo->exec($statement) === false) {
                throw new PDOException("Failed to configure session: {$statement}");
            }
        }

        $this->pdo = $pdo;
        $this->lost = false;
    }

    /**
     * Refuse a statement while a lost transaction is not rolled back. A bare ROLLBACK is
     * the caller ending that transaction, so it is let through and ends the refusal.
     *
     * @throws PDOException
     */
    private function guard(string $statement): void
    {
        if ($this->lostTransaction === null) {
            return;
        }

        if (\strcasecmp(\trim($statement), self::ROLLBACK) === 0) {
            $this->lostTransaction = null;

            return;
        }

        throw new PDOException('The transaction was lost with the connection: roll it back before running another statement', previous: $this->lostTransaction);
    }

    private function connect(): PhpPDO
    {
        if (\str_starts_with($this->dsn, 'sqlite:')) {
            return PdoSqlite::connect(
                $this->dsn,
                $this->username,
                $this->password,
                $this->config
            );
        }

        return new PhpPDO(
            $this->dsn,
            $this->username,
            $this->password,
            $this->config
        );
    }

    /**
     * Whether the open transaction was lost with the connection and is not rolled back yet: every statement but a
     * ROLLBACK is refused without being sent.
     */
    public function hasLostTransaction(): bool
    {
        return $this->lostTransaction !== null;
    }

    public function inTransaction(): bool
    {
        return $this->lostTransaction !== null || (! $this->lost && $this->pdo->inTransaction());
    }

    /**
     * Get the hostname from the DSN.
     *
     * @throws Exception
     */
    public function getHostname(): string
    {
        if ($this->hostname === null) {
            $parts = $this->parseDsn($this->dsn);

            /**
             * @var string $host
             */
            $host = $parts['host'] ?? throw new Exception('No host found in DSN');

            $this->hostname = $host;
        }

        return $this->hostname;
    }

    /**
     * Parse a PDO-style DSN string.
     *
     * @return array<string, string|int|float|bool|null>
     *
     * @throws InvalidArgumentException If the DSN is malformed.
     */
    private function parseDsn(string $dsn): array
    {
        if ($dsn === '' || ! \str_contains($dsn, ':')) {
            throw new InvalidArgumentException('Malformed DSN: missing driver separator.');
        }

        [$driver, $parameterString] = \explode(':', $dsn, 2);

        $parsed = ['driver' => \trim($driver)];

        if ($driver === self::SQLITE && $parameterString !== '') {
            $parsed['path'] = \ltrim($parameterString, '/');

            return $parsed;
        }

        $parameterSegments = \array_filter(\explode(';', $parameterString));

        foreach ($parameterSegments as $segment) {
            [$name, $rawValue] = \array_pad(\explode('=', $segment, 2), 2, null);

            $name = \trim((string) $name);
            $value = $rawValue !== null ? \trim($rawValue) : null;

            if ($value === 'true' || $value === 'false') {
                $value = $value === 'true';
            } elseif (\is_numeric($value)) {
                $value += 0;
            }

            $parsed[$name] = $value;
        }

        return $parsed;
    }
}
