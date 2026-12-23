<?php

namespace Utopia\Database\Adapter;

use Closure;
use DateTime as NativeDateTime;
use DateTimeZone;
use Exception;
use MongoDB\BSON\Int64;
use MongoDB\BSON\Regex;
use MongoDB\BSON\UTCDateTime;
use stdClass;
use Swoole\Coroutine;
use Throwable;
use Utopia\Database\Adapter;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Change;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\DateTime;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Identifier as IdentifierException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Timeout as TimeoutException;
use Utopia\Database\Exception\Transaction as TransactionException;
use Utopia\Database\Exception\Type as TypeException;
use Utopia\Database\Exception\Unconfirmed as UnconfirmedException;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Hook\Mongo\Permission as PermissionHook;
use Utopia\Database\Hook\Mongo\Read;
use Utopia\Database\Hook\Mongo\Tenant as TenantHook;
use Utopia\Database\Index;
use Utopia\Database\Operator;
use Utopia\Database\OperatorType;
use Utopia\Database\PermissionType;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Storage;
use Utopia\Database\Validator\BigInt;
use Utopia\Mongo\Client;
use Utopia\Mongo\Exception as MongoException;
use Utopia\Mongo\UnsentException;
use Utopia\Query\CursorDirection;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;

class Mongo extends Adapter implements Feature\Casting, Feature\Connection, Feature\Relationships, Feature\Schemaless, Feature\Timeouts, Feature\Upserts
{
    use Timeout;

    /**
     * @var array<string>
     */
    private array $operators = [
        '$eq',
        '$ne',
        '$lt',
        '$lte',
        '$gt',
        '$gte',
        '$in',
        '$nin',
        '$text',
        '$search',
        '$or',
        '$and',
        '$match',
        '$regex',
        '$not',
        '$nor',
        '$exists',
        '$elemMatch',
        '$all',
    ];

    protected Client $client;

    /**
     * The database the client was built for.
     */
    private string $default = '';

    /**
     * @var list<Read>
     */
    protected array $readHooks = [];

    private const int DEFAULT_BATCH_SIZE = 1000;

    /**
     * How many times a transaction that lost a write conflict ({@see self::WRITE_CONFLICT}) runs again. Concurrent
     * writes to one document, such as counters, conflict on every attempt but one, and 7.x's increments did not fail
     * under that load.
     */
    private const int WRITE_CONFLICT_RETRIES = 20;

    /**
     * Microseconds of the shortest wait before a transaction that lost a write conflict runs again; the wait is
     * randomised so the writers that conflicted do not retry in step.
     */
    private const int WRITE_CONFLICT_SLEEP = 5_000;

    /**
     * The collation of the `_uid` index: a lookup or upsert by id must use it to match what the
     * index treats as the same id.
     */
    private const array UID_COLLATION = ['locale' => 'en', 'strength' => 1];

    /**
     * How many times a commit whose result is unknown is sent again after the first attempt.
     */
    private const int COMMIT_RETRIES = 3;

    /**
     * Microseconds to wait before each commit retry, multiplied by the retry number.
     */
    private const int COMMIT_RETRY_SLEEP = 50_000;

    /**
     * The write concern a commit retry must carry, per the MongoDB transactions specification.
     */
    private const array COMMIT_RETRY_WRITE_CONCERN = ['w' => 'majority', 'wtimeout' => 10_000];

    private const int TYPE_MISMATCH = 14;

    private const int INDEX_NOT_FOUND = 27;

    private const int NAMESPACE_EXISTS = 48;

    private const int MAXIMUM_TIME_EXPIRED = 50;

    private const int INDEX_OPTIONS_CONFLICT = 85;

    private const int WRITE_CONFLICT = 112;

    private const int NO_SUCH_TRANSACTION = 251;

    private const int EXCEEDED_TIME_LIMIT = 262;

    private const int DUPLICATE_KEY = 11000;

    /**
     * The duplicate key error of an update on servers before 2.6.
     */
    private const int DUPLICATE_KEY_ON_UPDATE = 11001;

    private const int VALUE_OUT_OF_RANGE = 28764;

    private const int INVALID_REGULAR_EXPRESSION = 51091;

    /**
     * @var array<mixed>|null
     */
    private ?array $session = null;

    #[\Override]
    protected int $inTransaction = 0;

    protected bool $schemaless = false;

    private const array PREFIX_SWAPPED_KEYS = ['permissions', 'createdAt', 'updatedAt', 'collection'];

    /**
     * Every BSON type the driver writes but null. The deprecated undefined, dbPointer and symbol types are never written.
     */
    private const array NON_NULL_BSON_TYPES = [
        'double',
        'string',
        'object',
        'array',
        'binData',
        'objectId',
        'bool',
        'date',
        'regex',
        'javascript',
        'int',
        'timestamp',
        'long',
        'decimal',
        'minKey',
        'maxKey',
    ];

    /**
     * @throws MongoException
     */
    public function __construct(Client $client)
    {
        $this->client = $client;
        $this->database = $this->default = $client->getDatabase();
        $this->client->connect();
    }

    /**
     * Points the client at the database too, so operations follow it like every other adapter's. A name the client
     * refuses as empty points it back at the database it was built for.
     */
    #[\Override]
    public function setDatabase(string $name): static
    {
        parent::setDatabase($name);

        $database = $this->getDatabase() ?: $this->default;
        if ($database !== '') {
            $this->client->setDatabase($database);
        }

        return $this;
    }

    #[\Override]
    public function hostname(): string
    {
        return $this->client->getHost();
    }

    /**
     * The wire protocol has no connection id, so the client's object id names the connection: unique only within
     * the process and only while the client lives.
     */
    #[\Override]
    public function id(): string
    {
        return (string) \spl_object_id($this->client);
    }

    #[\Override]
    public function getDriver(): Client
    {
        return $this->client;
    }

    /**
     * @return array<Capability>
     */
    #[\Override]
    public function capabilities(): array
    {
        return array_merge(parent::capabilities(), [
            Capability::Objects,
            Capability::IndexFulltext,
            Capability::IndexTtl,
            Capability::Caching,
            Capability::Operators,
            Capability::TransactionRetries,
        ]);
    }

    #[\Override]
    public function setTimeout(int $milliseconds, Event $event = Event::All): void
    {
        $this->timeout = $milliseconds;
    }

    #[\Override]
    public function clearTimeout(Event $event = Event::All): void
    {
        $this->timeout = 0;
    }

    #[\Override]
    public function setSchemaless(bool $schemaless): static
    {
        $this->schemaless = $schemaless;

        return $this;
    }

    #[\Override]
    public function isSchemaless(): bool
    {
        return $this->schemaless;
    }

    #[\Override]
    public function supports(Capability $capability): bool
    {
        if ($capability === Capability::DefinedAttributes) {
            return ! $this->schemaless;
        }

        return parent::supports($capability);
    }

    protected function syncWriteHooks(): void
    {
    }

    protected function syncReadHooks(): void
    {
        $this->readHooks = [new PermissionHook($this->authorization)];
    }

    /**
     * @param  array<string, mixed>  $filters
     * @return array<string, mixed>
     */
    protected function applyTenantFilter(array $filters, string $collection): array
    {
        $tenantFilter = new TenantHook(
            $this->sharedTables,
            $this->getTenantFilters(...),
        );

        return $tenantFilter->applyFilters($filters, $collection);
    }

    /**
     * @param  array<string, mixed>  $filters
     * @return array<string, mixed>
     */
    protected function applyReadFilters(array $filters, string $collection, PermissionType $forPermission): array
    {
        $filters = $this->applyTenantFilter($filters, $collection);

        $this->syncReadHooks();
        foreach ($this->readHooks as $hook) {
            $filters = $hook->applyFilters($filters, $collection, $forPermission);
        }

        return $filters;
    }

    /**
     * @throws Exception
     * @throws MongoException
     */
    #[\Override]
    public function ping(): bool
    {
        /** @var \stdClass|array<string, mixed>|int $result */
        $result = $this->getClient()->query([
            'ping' => 1,
            'skipReadConcern' => true,
        ]);

        if ($result instanceof \stdClass && isset($result->ok)) {
            return (bool) $result->ok;
        }

        return false;
    }

    #[\Override]
    public function reconnect(): void
    {
        $this->client->connect();
    }

    /**
     * @throws Exception
     */
    protected function getClient(): Client
    {
        return $this->client;
    }

    /**
     * Start a new database transaction or increment the nesting counter. A standalone server has no transactions.
     *
     * @throws DatabaseException If the transaction cannot be started.
     */
    #[\Override]
    public function startTransaction(): bool
    {
        if (! $this->client->isReplicaSet()) {
            return true;
        }

        try {
            if ($this->inTransaction === 0 && ! $this->session) {
                $this->session = $this->client->startSession();
                $this->client->startTransaction($this->session);
            }
            $this->inTransaction++;

            return true;
        } catch (Throwable $e) {
            $this->session = null;
            $this->inTransaction = 0;
            throw new DatabaseException('Failed to start transaction: '.$e->getMessage(), $e->getCode(), $e);
        }
    }

    /**
     * Commit the current database transaction or decrement the nesting counter.
     *
     * @throws UnconfirmedException If the commit was sent but its result could not be confirmed.
     * @throws DatabaseException If the transaction cannot be committed, with an `Exception\Transaction` cause when
     *                           the server reports it aborted.
     */
    #[\Override]
    public function commitTransaction(): bool
    {
        if (! $this->client->isReplicaSet()) {
            return true;
        }

        try {
            if ($this->inTransaction === 0) {
                return false;
            }
            $this->inTransaction--;
            if ($this->inTransaction > 0) {
                return true;
            }
            if (! $this->session) {
                return false;
            }

            try {
                $this->commit($this->session);
            } finally {
                $this->endSession();
            }

            return true;
        } catch (Throwable $error) {
            $this->endSession();
            $this->inTransaction = 0;

            if ($error instanceof UnconfirmedException) {
                throw $error;
            }

            throw new DatabaseException('Failed to commit transaction: '.$error->getMessage(), $error->getCode(), $error);
        }
    }

    /**
     * Commit the session's transaction. When the result of the commit is unknown, only the commit is sent again.
     *
     * @param  array<mixed>  $session
     *
     * @throws TransactionException If the server reports the transaction aborted, so nothing of it is stored.
     * @throws UnconfirmedException If the commit was sent but its result could not be confirmed.
     * @throws Throwable
     */
    private function commit(array $session): void
    {
        try {
            $this->client->commitTransaction($session);
        } catch (Throwable $error) {
            if ($this->isUnknownCommitResult($error)) {
                $this->retryCommit($session, $error);

                return;
            }

            if (! $error instanceof MongoException) {
                throw new DatabaseException($error->getMessage(), $error->getCode(), $error);
            }

            throw $this->processException($error);
        }
    }

    /**
     * Send the commit again, up to COMMIT_RETRIES times after the first attempt, with a majority write concern so a
     * commit that already applied is reported as applied. A retry that was never sent is sent again.
     *
     * @param  array<mixed>  $session
     *
     * @throws TransactionException If the server reports the transaction aborted, so nothing of it is stored.
     * @throws UnconfirmedException If the commit still cannot be confirmed.
     */
    private function retryCommit(array $session, Throwable $unknown): void
    {
        for ($retry = 1; $retry <= self::COMMIT_RETRIES; $retry++) {
            $this->pause(self::COMMIT_RETRY_SLEEP * $retry);

            try {
                $this->client->commitTransaction($session, ['writeConcern' => self::COMMIT_RETRY_WRITE_CONCERN]);

                return;
            } catch (Throwable $error) {
                if ($error instanceof UnsentException || $this->isUnknownCommitResult($error)) {
                    continue;
                }

                if ($this->isAbortedCommit($error)) {
                    throw new TransactionException('The transaction was aborted while its commit was retried', previous: $error);
                }

                break;
            }
        }

        throw new UnconfirmedException('Failed to commit transaction: the commit could not be confirmed', previous: $unknown);
    }

    private function pause(int $microseconds): void
    {
        if (\extension_loaded('swoole') && Coroutine::getCid() > 0) {
            Coroutine::sleep($microseconds / 1_000_000);

            return;
        }

        \usleep($microseconds);
    }

    /**
     * Whether the commit reached the server but its result is unknown: the commit may have applied, so running the
     * transaction again could apply it twice. A commit that was never sent, or that the server labels transient,
     * applied nothing.
     */
    private function isUnknownCommitResult(Throwable $error): bool
    {
        if (! $error instanceof MongoException || $error instanceof UnsentException) {
            return false;
        }

        $labels = $error->getErrorLabels();
        if (\in_array(Client::TRANSIENT_TRANSACTION_ERROR, $labels, true)) {
            return false;
        }

        return \in_array(Client::UNKNOWN_TRANSACTION_COMMIT_RESULT, $labels, true)
            || $error->isNetworkError()
            || $this->client->isUnknownTransactionCommitResult($error);
    }

    private function isAbortedCommit(Throwable $error): bool
    {
        return $error instanceof MongoException
            && (
                \in_array(Client::TRANSIENT_TRANSACTION_ERROR, $error->getErrorLabels(), true)
                || $this->processException($error) instanceof TransactionException
            );
    }

    private function endSession(): void
    {
        if ($this->session !== null) {
            try {
                $this->client->endSessions([$this->session]);
            } catch (Throwable) {
                // Best effort: a dropped connection fails this, and that must not replace the outcome.
            }
        }
        $this->session = null;
    }

    /**
     * Roll back the current database transaction or decrement the nesting counter. A transaction the server already
     * aborted counts as rolled back.
     *
     * @throws DatabaseException If the rollback fails.
     */
    #[\Override]
    public function rollbackTransaction(): bool
    {
        if (! $this->client->isReplicaSet()) {
            return true;
        }

        try {
            if ($this->inTransaction === 0) {
                return false;
            }
            $this->inTransaction--;
            if ($this->inTransaction > 0) {
                return true;
            }
            if (! $this->session) {
                return false;
            }

            try {
                $this->client->abortTransaction($this->session);
            } catch (Throwable $e) {
                $e = $this->processException($e);
                if (! $e instanceof TransactionException) {
                    throw $e;
                }
            } finally {
                $this->endSession();
            }

            return true;
        } catch (Throwable $e) {
            $this->endSession();
            $this->inTransaction = 0;

            throw new DatabaseException('Failed to rollback transaction: '.$e->getMessage(), $e->getCode(), $e);
        }
    }

    /**
     * Run the callback in a transaction, retrying an attempt that failed transiently up to twice. Without savepoints
     * a call nested in an open transaction runs the callback in it, and a standalone server runs it without one.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     *
     * @throws Throwable
     */
    #[\Override]
    public function withTransaction(callable $callback): mixed
    {
        if (! $this->client->isReplicaSet() || $this->inTransaction > 0) {
            return $callback();
        }

        // An upsert with $setOnInsert hits a write conflict under the transaction's snapshot isolation.
        if ($this->isIgnoringDuplicates()) {
            return $callback();
        }

        $sleep = 50_000;
        $retries = 2;

        for ($attempts = 0; ; $attempts++) {
            try {
                $this->startTransaction();
                $result = $callback();
                $this->commitTransaction();

                return $result;
            } catch (Throwable $action) {
                try {
                    $this->rollbackTransaction();
                } catch (Throwable) {
                    // The attempt's failure is the one retried or thrown.
                } finally {
                    $this->endSession();
                    $this->inTransaction = 0;
                }

                if (! parent::isRetryable($action)) {
                    throw $action;
                }

                if (self::isWriteConflict($action) && $attempts < self::WRITE_CONFLICT_RETRIES) {
                    \usleep(\random_int(self::WRITE_CONFLICT_SLEEP, 4 * self::WRITE_CONFLICT_SLEEP) * \min($attempts + 1, 5));

                    continue;
                }

                if ($attempts < $retries) {
                    \usleep($sleep * ($attempts + 1));

                    continue;
                }

                throw $action;
            }
        }
    }

    private static function isWriteConflict(Throwable $failure): bool
    {
        for ($error = $failure; $error !== null; $error = $error->getPrevious()) {
            if ($error->getCode() === self::WRITE_CONFLICT) {
                return true;
            }
        }

        return false;
    }

    /**
     * A standalone server has no transactions, so withTransaction() runs the callback once and retries nothing. The
     * failure is classified first, so a failure that is never retried needs no round trip to a server that may be
     * gone.
     */
    #[\Override]
    public function isRetryable(Throwable $failure): bool
    {
        return parent::isRetryable($failure) && $this->client->isReplicaSet();
    }

    /**
     * A MongoDB error is transient when the server labels it so, when it is a network error, when the command was
     * never sent, or when the adapter maps it to an aborted transaction.
     */
    #[\Override]
    protected function isTransient(Throwable $error): bool
    {
        if (
            $error instanceof MongoException
            && (
                $error instanceof UnsentException
                || $error->isTransientError()
                || $this->processException($error) instanceof TransactionException
            )
        ) {
            return true;
        }

        return parent::isTransient($error);
    }

    #[\Override]
    public function create(string $name): bool
    {
        return true;
    }

    /**
     * Moves every collection into the new database with `renameCollection`, then drops the emptied one. A failure
     * part way moves the collections already moved back, newest first, and is thrown. A sharded cluster cannot move
     * a collection between databases, so it refuses the rename, as do shared tables, whose database other tenants
     * share. {@see Database::update()} then points this adapter, and so its client, at the new name.
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function update(string $name, string $new): bool
    {
        if ($this->hasSharedTables()) {
            throw new DatabaseException('Cannot rename a database while shared tables are enabled');
        }

        $name = $this->filter($name);
        $new = $this->filter($new);
        $client = $this->getClient();

        /** @var stdClass $hello */
        $hello = $client->query(['hello' => 1], 'admin');
        if (($hello->msg ?? null) === 'isdbgrid') {
            throw new DatabaseException('Renaming a database is not supported on a sharded MongoDB cluster');
        }

        $databases = $this->getDatabaseNames();

        if (! \in_array($name, $databases, true)) {
            throw new NotFoundException('Database not found');
        }

        if (\in_array($new, $databases, true)) {
            throw new DuplicateException('Database already exists');
        }

        $moved = [];
        try {
            foreach ($this->getCollectionNames($name) as $collection) {
                $client->query(['renameCollection' => "{$name}.{$collection}", 'to' => "{$new}.{$collection}"], 'admin');
                $moved[] = $collection;
            }
        } catch (Throwable $error) {
            foreach (\array_reverse($moved) as $collection) {
                $client->query(['renameCollection' => "{$new}.{$collection}", 'to' => "{$name}.{$collection}"], 'admin');
            }

            throw $error instanceof MongoException ? $this->processException($error) : $error;
        }

        $client->dropDatabase([], $name);

        return true;
    }

    /**
     * The collections of a database a rename moves: every one but the server's own.
     *
     * @return list<string>
     *
     * @throws DatabaseException When the server pages the listing, which a rename cannot move in one pass
     */
    private function getCollectionNames(string $database): array
    {
        /** @var stdClass $listed */
        $listed = $this->getClient()->query(['listCollections' => 1, 'nameOnly' => true], $database);
        /** @var stdClass $cursor */
        $cursor = $listed->cursor;
        if (! empty($cursor->id)) {
            throw new DatabaseException('Database has more collections than one listing returns, so it cannot be renamed');
        }

        /** @var array<stdClass> $collections */
        $collections = $cursor->firstBatch ?? [];
        $names = [];
        foreach ($collections as $collection) {
            $collectionName = $collection->name ?? null;
            if (\is_string($collectionName) && ! \str_starts_with($collectionName, 'system.')) {
                $names[] = $collectionName;
            }
        }

        return $names;
    }

    /**
     * @return list<string>
     */
    private function getDatabaseNames(): array
    {
        /** @var stdClass $listed */
        $listed = $this->getClient()->listDatabaseNames();
        /** @var array<stdClass> $databases */
        $databases = $listed->databases ?? [];

        $names = [];
        foreach ($databases as $database) {
            $databaseName = $database->name ?? null;
            if (\is_string($databaseName)) {
                $names[] = $databaseName;
            }
        }

        return $names;
    }

    /**
     * MongoDB creates a database on its first write, so only a database holding data is listed and exists.
     *
     * @throws Exception
     */
    #[\Override]
    public function exists(string $database): bool
    {
        return \in_array($this->filter($database), $this->getDatabaseNames(), true);
    }

    /**
     * An empty database name asks the current database.
     */
    #[\Override]
    public function collectionExists(string $database, string $collection): bool
    {
        $database = $this->filter($database);

        try {
            /** @var \stdClass $result */
            $result = $this->getClient()->query([
                'listCollections' => 1,
                'filter' => ['name' => $this->getNamespace().'_'.$this->filter($collection)],
            ], $database === '' ? null : $database);

            /** @var \stdClass $cursor */
            $cursor = $result->cursor;
            /** @var array<mixed> $firstBatch */
            $firstBatch = $cursor->firstBatch;

            return ! empty($firstBatch);
        } catch (Exception) {
            return false;
        }
    }

    /**
     * @return array<Document>
     *
     * @throws Exception
     */
    #[\Override]
    public function list(): array
    {
        /** @var array<Document> $list */
        $list = [];

        /** @var \stdClass $databaseNames */
        $databaseNames = $this->getClient()->listDatabaseNames();
        /** @var array<Document> $databaseNamesArray */
        $databaseNamesArray = (array) $databaseNames;
        foreach ($databaseNamesArray as $value) {
            $list[] = $value;
        }

        return $list;
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function delete(string $name): bool
    {
        $this->getClient()->dropDatabase([], $this->filter($name));

        return true;
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     *
     * @throws Exception
     */
    #[\Override]
    public function createCollection(string $collection, array $attributes = [], array $indexes = []): bool
    {
        $id = $this->getNamespace().'_'.$this->filter($collection);
        $shared = $this->hasSharedTables() || $collection === Database::METADATA;

        if (! $this->inTransaction && $shared && $this->collectionExists($this->getDatabase(), $collection)) {
            return $this->adoptCollection($id, $attributes, $indexes);
        }

        try {
            $options = $this->getTransactionOptions();
            $this->getClient()->createCollection($id, $options);
        } catch (MongoException $error) {
            $error = \str_contains($error->getMessage(), 'Collection Exists')
                ? new DuplicateException('Collection already exists', previous: $error)
                : $this->processException($error);
            if ($error instanceof DuplicateException && $shared) {
                return $this->adoptCollection($id, $attributes, $indexes, $error);
            }
            throw $error;
        }

        if ($shared) {
            return $this->createCollectionIndexes($id, $attributes, $indexes);
        }

        try {
            $indexed = $this->createCollectionIndexes($id, $attributes, $indexes);
        } catch (Throwable $error) {
            $this->dropCreatedCollection($id);

            throw $error;
        }

        if (! $indexed) {
            $this->dropCreatedCollection($id);
        }

        return $indexed;
    }

    /**
     * Give a shared or metadata collection another creator made the indexes it is declared with, then report it as
     * existing, so the caller treats it as a collection it did not create and never drops it.
     *
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     * @return false When an index could not be created
     *
     * @throws DuplicateException Once the indexes exist
     */
    private function adoptCollection(string $id, array $attributes, array $indexes, ?DuplicateException $exists = null): bool
    {
        if (! $this->createCollectionIndexes($id, $attributes, $indexes)) {
            return false;
        }

        throw $exists ?? new DuplicateException('Collection already exists');
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     * @return bool False when an index could not be created
     *
     * @throws Exception
     */
    private function createCollectionIndexes(string $id, array $attributes, array $indexes): bool
    {
        $internalIndex = [
            [
                'key' => [Storage::UID => $this->getOrder(OrderDirection::Asc)],
                'name' => Storage::UID,
                'unique' => true,
                'collation' => [
                    'locale' => 'en',
                    'strength' => 1,
                ],
            ],
            [
                'key' => [Storage::CREATED_AT => $this->getOrder(OrderDirection::Asc)],
                'name' => Storage::CREATED_AT,
            ],
            [
                'key' => [Storage::UPDATED_AT => $this->getOrder(OrderDirection::Asc)],
                'name' => Storage::UPDATED_AT,
            ],
            [
                'key' => [Storage::PERMISSIONS => $this->getOrder(OrderDirection::Asc)],
                'name' => Storage::PERMISSIONS,
            ],
        ];

        if ($this->sharedTables) {
            foreach ($internalIndex as &$index) {
                $index['key'] = array_merge([Storage::TENANT => $this->getOrder(OrderDirection::Asc)], $index['key']);
            }
            unset($index);
        }

        try {
            $options = $this->getTransactionOptions();
            $indexesCreated = $this->client->createIndexes($id, $internalIndex, $options);
        } catch (Exception $error) {
            throw $this->indexCreationError($error);
        }

        if (! $indexesCreated) {
            return false;
        }

        if (! empty($indexes)) {
            /**
             * Each new index has format ['key' => [$attribute => $order], 'name' => $name, 'unique' => $unique]
             */
            $newIndexes = [];

            foreach ($indexes as $indexPosition => $index) {
                $key = [];
                $unique = false;
                $indexType = $index->type;

                if ($this->shouldAddTenantToIndex($index)) {
                    $key[Storage::TENANT] = $this->getOrder(OrderDirection::Asc);
                }

                foreach ($index->attributes as $attributePosition => $attribute) {
                    $attribute = $this->filter($this->getInternalKeyForAttribute($attribute));

                    switch ($indexType) {
                        case IndexType::Key:
                        case IndexType::Ttl:
                            $order = $this->getOrder($index->orders[$attributePosition] ?? OrderDirection::Asc);
                            break;
                        case IndexType::Fulltext:
                            $order = 'text';
                            break;
                        case IndexType::Unique:
                            $order = $this->getOrder($index->orders[$attributePosition] ?? OrderDirection::Asc);
                            $unique = true;
                            break;
                        default:
                            return false;
                    }

                    $key[$attribute] = $order;
                }

                $newIndexes[$indexPosition] = [
                    'key' => $key,
                    'name' => $this->filter($index->key),
                    'unique' => $unique,
                ];

                if ($indexType === IndexType::Fulltext) {
                    $newIndexes[$indexPosition]['default_language'] = 'none';
                }

                if ($indexType === IndexType::Ttl && $index->ttl > 0) {
                    $newIndexes[$indexPosition]['expireAfterSeconds'] = $index->ttl;
                }

                if (in_array($indexType, [IndexType::Unique, IndexType::Key])) {
                    $fields = [];
                    foreach ($index->attributes as $indexedAttribute) {
                        $attributeType = null;
                        foreach ($attributes as $collectionAttribute) {
                            if ($collectionAttribute->key === $indexedAttribute) {
                                $attributeType = $collectionAttribute->type;
                                break;
                            }
                        }

                        $fields[$this->filter($this->getInternalKeyForAttribute($indexedAttribute))] = $attributeType;
                    }
                    if (! empty($fields)) {
                        $newIndexes[$indexPosition]['partialFilterExpression'] = $this->getPartialFilterExpression($indexType, $fields);
                    }
                }
            }

            try {
                $options = $this->getTransactionOptions();
                $indexesCreated = $this->getClient()->createIndexes($id, \array_values($newIndexes), $options);
            } catch (Exception $error) {
                throw $this->indexCreationError($error);
            }

            if (! $indexesCreated) {
                return false;
            }
        }

        return true;
    }

    /**
     * An index the collection's indexes conflict with, such as one under the same name with other options
     * ({@see self::INDEX_OPTIONS_CONFLICT}), is an index error of the create, not the collection already existing.
     */
    private function indexCreationError(Exception $error): Throwable
    {
        $mapped = $this->processException($error);

        return $mapped instanceof DuplicateException
            ? new IndexException($mapped->getMessage(), previous: $error)
            : $mapped;
    }

    /**
     * Drop a collection this call created but could not finish. Inside a transaction the collection is left to the
     * transaction's abort, since MongoDB runs no drop in a multi-document transaction and one outside it would not
     * see the uncommitted collection.
     */
    private function dropCreatedCollection(string $id): void
    {
        if ($this->inTransaction > 0) {
            return;
        }

        try {
            $this->getClient()->dropCollection($id);
        } catch (Throwable) {
            // Best effort: the creation's own failure is what the caller needs.
        }
    }

    /**
     * @return array<Document>
     *
     * @throws Exception
     */
    protected function listCollections(): array
    {
        /** @var array<Document> $list */
        $list = [];

        // Note: listCollections is a metadata operation that should not run in transactions
        // to avoid transaction conflicts and readConcern issues
        /** @var \stdClass $collectionNames */
        $collectionNames = $this->getClient()->listCollectionNames();
        /** @var array<Document> $collectionNamesArray */
        $collectionNamesArray = (array) $collectionNames;
        foreach ($collectionNamesArray as $value) {
            $list[] = $value;
        }

        return $list;
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function deleteCollection(string $collection): bool
    {
        $id = $this->getNamespace().'_'.$this->filter($collection);

        return (bool) $this->getClient()->dropCollection($id);
    }

    #[\Override]
    public function analyzeCollection(string $collection): bool
    {
        return false;
    }

    #[\Override]
    public function createAttribute(string $collection, Attribute $attribute): bool
    {
        return true;
    }

    /**
     * @param  list<Attribute>  $attributes
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function createAttributes(string $collection, array $attributes): bool
    {
        return true;
    }

    #[\Override]
    public function updateAttribute(string $collection, string $key, Attribute $attribute): bool
    {
        if ($attribute->key !== $key) {
            return $this->renameAttribute($collection, $key, $attribute->key);
        }

        return true;
    }

    /**
     * @throws DatabaseException
     * @throws MongoException
     */
    #[\Override]
    public function deleteAttribute(string $collection, string $key): bool
    {
        $collection = $this->getNamespace().'_'.$this->filter($collection);

        $this->getClient()->update(
            $collection,
            [],
            ['$unset' => [$this->escapeMongoFieldName($this->getInternalKeyForAttribute($key)) => '']],
            multi: true
        );

        return true;
    }

    #[\Override]
    public function getSchemaAttributes(string $collection): array
    {
        return [];
    }

    #[\Override]
    public function getSchemaIndexes(string $collection): array
    {
        return [];
    }

    #[\Override]
    public function getColumnType(Attribute $attribute): ?string
    {
        return null;
    }

    /**
     * @throws DatabaseException
     * @throws MongoException
     */
    #[\Override]
    public function renameAttribute(string $collection, string $id, string $name): bool
    {
        $collection = $this->getNamespace().'_'.$this->filter($collection);

        $from = $this->escapeMongoFieldName($this->getInternalKeyForAttribute($id));
        $to = $this->escapeMongoFieldName($this->getInternalKeyForAttribute($name));
        $options = $this->getTransactionOptions();

        $this->getClient()->update(
            $collection,
            [],
            ['$rename' => [$from => $to]],
            multi: true,
            options: $options
        );

        return true;
    }

    /**
     * Create a relationship between collections. No-op for MongoDB since relationships are virtual.
     */
    #[\Override]
    public function createRelationship(string $collection, Relationship $relationship): bool
    {
        return true;
    }

    /**
     * Renames the stored relationship fields and rebuilds the user indexes over them. Each collection the rename
     * touches, the junction of a many-to-many relationship or else this collection then the related one, has its
     * fields renamed and then each user index over a renamed field dropped and created on the new field. The
     * junction's indexes are not rebuilt and relationship indexes are left to renameIndex.
     *
     * The definition of every collection renamed is read once, before any write, as are a many-to-many relationship's
     * two collections to name its junction. Under shared tables a definition is the row of the adapter's tenant, else
     * the row without a tenant, else the update fails with "Collection not found" before any write. The definition's
     * tenant owns its collection's rename: only that tenant's documents move, or every document when the definition
     * has no tenant. A user index this method would rebuild that another tenant's definition lists is neither dropped
     * nor rebuilt: it stays on the old field and keeps serving that tenant, so it does not cover the renamed
     * documents. That does not hold for the relationship index: renameIndex drops and recreates it for every tenant.
     *
     * Each write is added to an undo log before it runs: the field rename of a collection, the rebuild of an index. On
     * failure the log is walked in strict reverse, every step attempted although another fails: an index is dropped
     * if present and created as the engine held it before, its create skipped when the drop fails; a field rename is
     * reversed field by field on the owner's documents that hold the new field and not the original. With every step
     * done the error is rethrown unchanged.
     *
     * @throws DatabaseException When a step of the rollback fails, naming the collection ids of the failed steps, with
     *                           the error as its previous; or under shared tables when a definition is missing
     * @throws Exception
     */
    #[\Override]
    public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
    {
        $relatedCollection = $relationship->relatedCollection;
        $key = $relationship->key ?? '';
        $twoWayKey = $relationship->twoWayKey ?? '';
        $newKey = $update->key;
        $newTwoWayKey = $update->twoWayKey;
        $twoWay = $update->twoWay ?? $relationship->twoWay;
        $renamesKey = $newKey !== null && $key !== $newKey;
        $renamesTwoWayKey = $newTwoWayKey !== null && $twoWayKey !== $newTwoWayKey;

        /** @var array<string, array<string, string>> $renames */
        $renames = [];
        /** @var array<string, string> $junction */
        $junction = [];

        switch ($relationship->type) {
            case RelationshipType::OneToOne:
                if (($twoWay || $side === RelationshipSide::Parent) && $renamesKey) {
                    $renames[$collection][$key] = $newKey;
                }
                if (($twoWay || $side === RelationshipSide::Child) && $renamesTwoWayKey) {
                    $renames[$relatedCollection][$twoWayKey] = $newTwoWayKey;
                }
                break;
            case RelationshipType::OneToMany:
                if ($side === RelationshipSide::Parent) {
                    if ($renamesTwoWayKey) {
                        $renames[$relatedCollection][$twoWayKey] = $newTwoWayKey;
                    }
                } elseif ($renamesKey) {
                    $renames[$collection][$key] = $newKey;
                }
                break;
            case RelationshipType::ManyToOne:
                if ($side === RelationshipSide::Child) {
                    if ($renamesTwoWayKey) {
                        $renames[$relatedCollection][$twoWayKey] = $newTwoWayKey;
                    }
                } elseif ($renamesKey) {
                    $renames[$collection][$key] = $newKey;
                }
                break;
            case RelationshipType::ManyToMany:
                if ($renamesKey) {
                    $junction[$key] = $newKey;
                }
                if ($renamesTwoWayKey) {
                    $junction[$twoWayKey] = $newTwoWayKey;
                }
                if ($junction !== []) {
                    $renames[$this->getJunctionId($collection, $relatedCollection, $side)] = $junction;
                }
                break;
        }

        /** @var array<string, Document> $definitions */
        $definitions = [];
        foreach (\array_keys($renames) as $collectionId) {
            $definitions[$collectionId] = $this->getDefinition((string) $collectionId);
        }

        /** @var list<array{string, list<Closure(): void>}> $undo */
        $undo = [];

        try {
            foreach ($renames as $collectionId => $fields) {
                $collectionId = (string) $collectionId;
                $definition = $definitions[$collectionId];
                $owner = $this->sharedTables ? $definition->getTenant() : null;
                $name = $this->getNamespace().'_'.$this->filter($collectionId);

                $restores = [];
                foreach ($fields as $original => $renamed) {
                    $original = (string) $original;
                    $restores[] = fn () => $this->restoreField($name, $original, $renamed, $owner);
                }
                $undo[] = [$collectionId, $restores];
                $this->renameFields($name, $fields, $owner);

                if ($junction === []) {
                    $this->rebuildIndexes($collectionId, $definition, $fields, $owner, $undo);
                }
            }
        } catch (Throwable $error) {
            $this->compensateRelationshipUpdate($undo, $error);
        }

        return true;
    }

    /**
     * The definition of a collection. Under shared tables it is the row of the adapter's tenant, else the row without a
     * tenant, whichever order the engine returns them in.
     *
     * @throws DatabaseException When tables are shared and neither row exists
     */
    private function getDefinition(string $collection): Document
    {
        $metadata = new Document([Document::ID => Database::METADATA]);
        $name = $this->getNamespace().'_'.$this->filter(Database::METADATA);
        $filters = $this->applyTenantFilter([Storage::UID => $collection], Database::METADATA);

        try {
            /** @var stdClass $cursor */
            $cursor = $this->client->find($name, $filters, $this->getTransactionOptions())->cursor;
            /** @var array<mixed> $rows */
            $rows = $cursor->firstBatch ?? [];
        } catch (MongoException $exception) {
            throw $this->processException($exception);
        }

        $definitions = \array_map(fn (mixed $row): Document => $this->documentFromRow($metadata, $row), $rows);

        if (! $this->sharedTables) {
            return $definitions[0] ?? new Document([]);
        }

        $tenant = $this->getTenant();
        $unowned = null;
        foreach ($definitions as $definition) {
            if ($definition->getTenant() === $tenant) {
                return $definition;
            }
            if ($definition->getTenant() === null) {
                $unowned ??= $definition;
            }
        }

        return $unowned ?? throw new DatabaseException('Collection not found');
    }

    /**
     * Renames the fields of the owner's documents, or of every document when the owner is null.
     *
     * @param  array<string, string>  $renames
     *
     * @throws Exception
     */
    private function renameFields(string $name, array $renames, int|string|null $owner): void
    {
        $fields = [];
        foreach ($renames as $from => $to) {
            $fields[$this->escapeMongoFieldName((string) $from)] = $this->escapeMongoFieldName($to);
        }

        $this->getClient()->update($name, self::ownedBy($owner), ['$rename' => $fields], multi: true);
    }

    /**
     * Renames a field back on the owner's documents that have the renamed field and not the original, so it can run
     * again and never overwrites a document the forward rename did not reach.
     *
     * @throws Exception
     */
    private function restoreField(string $name, string $original, string $renamed, int|string|null $owner): void
    {
        $original = $this->escapeMongoFieldName($original);
        $renamed = $this->escapeMongoFieldName($renamed);

        $this->getClient()->update(
            $name,
            [$renamed => ['$exists' => true], $original => ['$exists' => false]] + self::ownedBy($owner),
            ['$rename' => [$renamed => $original]],
            multi: true,
        );
    }

    /**
     * @return array<string, int|string>
     */
    private static function ownedBy(int|string|null $owner): array
    {
        return $owner === null ? [] : [Storage::TENANT => $owner];
    }

    /**
     * Rebuilds each user index of the definition whose fields the renames move. The metadata may name either side of
     * a rename: the original field going forward, the renamed one when the Database layer reverses a rename after
     * restoring the metadata. So the index the engine holds is the one the metadata lists with each renamed field
     * mapped back to its original, and the index rebuilt is the one with each original mapped to its renamed field;
     * an index whose two match is left as it is. An index another tenant's definition lists is neither dropped nor
     * rebuilt.
     *
     * @param  array<string, string>  $renames  The renamed field of each original
     * @param  list<array{string, list<Closure(): void>}>  $undo  The undo log, which each rebuild is added to before
     *                                                            its index is dropped
     *
     * @throws Exception
     */
    private function rebuildIndexes(string $collection, Document $definition, array $renames, int|string|null $owner, array &$undo): void
    {
        $shared = $this->getSharedIndexes($collection, $owner);

        $originals = [];
        foreach ($renames as $original => $renamed) {
            $originals[$renamed] = (string) $original;
        }

        $types = [];
        foreach (self::collectionAttributes($definition) as $attribute) {
            $types[$attribute->key] = $attribute->type->value;
        }
        foreach ($originals as $renamed => $original) {
            $type = $types[$original] ?? $types[$renamed] ?? null;
            if ($type !== null) {
                $types[$original] ??= $type;
                $types[$renamed] ??= $type;
            }
        }

        $generated = [];
        foreach ($renames as $original => $renamed) {
            $generated[] = Index::RELATIONSHIP_PREFIX.$original;
            $generated[] = Index::RELATIONSHIP_PREFIX.$renamed;
        }

        foreach (self::collectionIndexes($definition) as $index) {
            if (\in_array($index->key, $generated, true) || \in_array(\strtolower($index->key), $shared, true)) {
                continue;
            }

            $held = self::renameIndexed($index->attributes, $originals);
            $rebuilt = self::renameIndexed($index->attributes, $renames);
            if ($held === $rebuilt) {
                continue;
            }

            $original = $index->withAttributes($held);
            $undo[] = [$collection, [fn () => $this->restoreIndex($collection, $original, self::indexTypes($held, $types))]];
            $this->deleteIndex($collection, $index->key);
            $this->createIndex($collection, $index->withAttributes($rebuilt), self::indexTypes($rebuilt, $types));
        }
    }

    /**
     * The indexed attributes with each attribute, or the attribute an object path starts with, renamed.
     *
     * @param  list<string>  $attributes
     * @param  array<string, string>  $renames
     * @return list<string>
     */
    private static function renameIndexed(array $attributes, array $renames): array
    {
        return \array_map(static function (string $attribute) use ($renames): string {
            $parts = \explode('.', $attribute, 2);

            return isset($renames[$parts[0]])
                ? \implode('.', [$renames[$parts[0]], ...\array_slice($parts, 1)])
                : $attribute;
        }, $attributes);
    }

    /**
     * The type of each indexed attribute, by the attribute or object path it indexes.
     *
     * @param  list<string>  $attributes
     * @param  array<string, string>  $types  The type of each attribute, by key
     * @return array<string, string>
     */
    private static function indexTypes(array $attributes, array $types): array
    {
        $indexTypes = [];
        foreach ($attributes as $attribute) {
            $base = \explode('.', $attribute, 2)[0];
            if (isset($types[$base])) {
                $indexTypes[$attribute] = $types[$base];
            }
        }

        return $indexTypes;
    }

    /**
     * Walks the undo log of a relationship update in strict reverse, every compensating action attempted although
     * another fails.
     *
     * @param  list<array{string, list<Closure(): void>}>  $undo  The collection id and compensating actions of each
     *                                                            step, in the order the steps ran
     *
     * @throws DatabaseException When an action fails, naming the collection ids of the failed steps, with the error as
     *                           its previous
     * @throws Throwable The error, when every action succeeds
     */
    private function compensateRelationshipUpdate(array $undo, Throwable $error): never
    {
        $failed = [];
        $failure = null;

        foreach (\array_reverse($undo) as [$collection, $actions]) {
            foreach ($actions as $action) {
                try {
                    $action();
                } catch (Throwable $exception) {
                    if (! \in_array($collection, $failed, true)) {
                        $failed[] = $collection;
                    }
                    $failure ??= $exception;
                }
            }
        }

        if ($failure === null) {
            throw $error;
        }

        $message = "Failed to restore the fields and indexes of '".\implode("', '", $failed)."' (rollback incomplete): ".$failure->getMessage();
        $message .= ' | Cause: '.$error->getMessage();

        throw new DatabaseException($message, previous: $error);
    }

    /**
     * Drops the index if the engine holds it and creates it as given; a drop that fails otherwise skips the create.
     *
     * @param  array<string, string>  $types
     *
     * @throws Exception
     */
    private function restoreIndex(string $collection, Index $index, array $types): void
    {
        $this->dropIndexIfPresent($collection, $index->key);
        $this->createIndex($collection, $index, $types);
    }

    /**
     * @throws Exception
     */
    private function dropIndexIfPresent(string $collection, string $key): void
    {
        try {
            $this->deleteIndex($collection, $key);
        } catch (MongoException $exception) {
            if ($exception->getCode() !== self::INDEX_NOT_FOUND) {
                throw $exception;
            }
        }
    }

    /**
     * @throws MongoException
     * @throws Exception
     */
    #[\Override]
    public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
    {
        $collectionName = $this->getNamespace().'_'.$this->filter($collection);
        $relatedCollectionName = $this->getNamespace().'_'.$this->filter($relationship->relatedCollection);
        $escapedKey = $this->escapeMongoFieldName($relationship->key ?? '');
        $escapedTwoWayKey = $this->escapeMongoFieldName($relationship->twoWayKey ?? '');

        switch ($relationship->type) {
            case RelationshipType::OneToOne:
                if ($side === RelationshipSide::Parent) {
                    $this->getClient()->update($collectionName, [], ['$unset' => [$escapedKey => '']], multi: true);
                    if ($relationship->twoWay) {
                        $this->getClient()->update($relatedCollectionName, [], ['$unset' => [$escapedTwoWayKey => '']], multi: true);
                    }
                } else {
                    $this->getClient()->update($relatedCollectionName, [], ['$unset' => [$escapedTwoWayKey => '']], multi: true);
                    if ($relationship->twoWay) {
                        $this->getClient()->update($collectionName, [], ['$unset' => [$escapedKey => '']], multi: true);
                    }
                }
                break;
            case RelationshipType::OneToMany:
                if ($side === RelationshipSide::Parent) {
                    $this->getClient()->update($relatedCollectionName, [], ['$unset' => [$escapedTwoWayKey => '']], multi: true);
                } else {
                    $this->getClient()->update($collectionName, [], ['$unset' => [$escapedKey => '']], multi: true);
                }
                break;
            case RelationshipType::ManyToOne:
                if ($side === RelationshipSide::Parent) {
                    $this->getClient()->update($collectionName, [], ['$unset' => [$escapedKey => '']], multi: true);
                } else {
                    $this->getClient()->update($relatedCollectionName, [], ['$unset' => [$escapedTwoWayKey => '']], multi: true);
                }
                break;
            case RelationshipType::ManyToMany:
                $this->getClient()->dropCollection($this->getJunctionName($collection, $relationship->relatedCollection, $side));
                break;
        }

        return true;
    }

    /**
     * The namespaced junction collection of a many-to-many relationship, named after the parent's sequence first.
     *
     * @throws DatabaseException
     */
    private function getJunctionName(string $collection, string $relatedCollection, RelationshipSide $side): string
    {
        $metadataCollection = new Document([Document::ID => Database::METADATA]);

        return $this->getNamespace().'_'.$this->filter(self::junctionId(
            $this->getDocument($metadataCollection, $collection),
            $this->getDocument($metadataCollection, $relatedCollection),
            $side,
        ));
    }

    /**
     * The collection id of a many-to-many relationship's junction, from the definitions {@see self::getDefinition()}
     * reads.
     *
     * @throws DatabaseException
     */
    private function getJunctionId(string $collection, string $relatedCollection, RelationshipSide $side): string
    {
        return self::junctionId($this->getDefinition($collection), $this->getDefinition($relatedCollection), $side);
    }

    /**
     * @throws DatabaseException When a definition is empty
     */
    private static function junctionId(Document $collection, Document $relatedCollection, RelationshipSide $side): string
    {
        if ($collection->isEmpty() || $relatedCollection->isEmpty()) {
            throw new DatabaseException('Collection or related collection not found');
        }

        return $side === RelationshipSide::Parent
            ? '_'.$collection->getSequence().'_'.$relatedCollection->getSequence()
            : '_'.$relatedCollection->getSequence().'_'.$collection->getSequence();
    }

    /**
     * @param  array<string, string>  $indexAttributeTypes
     * @param  array<string, mixed>  $collation
     *
     * @throws Exception
     */
    #[\Override]
    public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
    {
        $name = $this->getNamespace().'_'.$this->filter($collection);
        $id = $this->filter($index->key);
        $type = $index->type;
        $indexedAttributes = $index->attributes;
        $attributes = $indexedAttributes;
        $ttl = $index->ttl;
        /** @var array<string, mixed> $indexes */
        $indexes = [];
        $options = [];
        $indexes['name'] = $id;

        /** @var array<string, int|string> $indexKey */
        $indexKey = [];

        if ($this->shouldAddTenantToIndex($type)) {
            $indexKey[Storage::TENANT] = $this->getOrder(OrderDirection::Asc);
        }

        foreach ($attributes as $position => $attribute) {
            if (isset($indexAttributeTypes[$attribute]) && \str_contains($attribute, '.') && $indexAttributeTypes[$attribute] === ColumnType::Object->value) {
                $dottedAttributes = \explode('.', $attribute);
                $expandedAttributes = array_map(fn (string $part): string => $this->filter($part), $dottedAttributes);
                $attributes[$position] = implode('.', $expandedAttributes);
            } else {
                $attributes[$position] = $this->filter($this->getInternalKeyForAttribute($attribute));
            }

            $orderType = $this->getOrder($index->orders[$position] ?? OrderDirection::Asc);
            $indexKey[$attributes[$position]] = $orderType;

            switch ($type) {
                case IndexType::Key:
                    break;
                case IndexType::Fulltext:
                    $indexKey[$attributes[$position]] = 'text';
                    break;
                case IndexType::Unique:
                    $indexes['unique'] = true;
                    break;
                case IndexType::Ttl:
                    break;
                default:
                    return false;
            }
        }

        $indexes['key'] = $indexKey;

        if (! empty($collation) &&
            $type !== IndexType::Fulltext) {
            $indexes['collation'] = [
                'locale' => 'en',
                'strength' => 1,
            ];
        }

        /**
         * Text index language configuration
         * Set to 'none' to disable stop words (words like 'other', 'the', 'a', etc.)
         * This ensures all words are indexed and searchable
         */
        if ($type === IndexType::Fulltext) {
            $indexes['default_language'] = 'none';
        }

        if ($type === IndexType::Ttl && $ttl > 0) {
            $indexes['expireAfterSeconds'] = $ttl;
        }

        if (in_array($type, [IndexType::Unique, IndexType::Key])) {
            $fields = [];
            foreach ($attributes as $position => $filteredAttribute) {
                $fields[$filteredAttribute] = self::indexedColumnType($indexAttributeTypes[$indexedAttributes[$position]] ?? '');
            }
            if (! empty($fields)) {
                $indexes['partialFilterExpression'] = $this->getPartialFilterExpression($type, $fields);
            }
        }
        try {
            $result = $this->client->createIndexes($name, [$indexes], $options);

            // Wait for unique index to be fully built before returning
            // MongoDB builds indexes asynchronously, so we need to wait for completion
            // to ensure unique constraints are enforced immediately
            if ($type === IndexType::Unique) {
                $maxRetries = 10;
                $retryCount = 0;
                $baseDelay = 50000; // 50ms
                $maxDelay = 500000; // 500ms

                while ($retryCount < $maxRetries) {
                    try {
                        /** @var \stdClass $indexList */
                        $indexList = $this->client->query([
                            'listIndexes' => $name,
                        ]);

                        /** @var \stdClass $indexListCursor */
                        $indexListCursor = $indexList->cursor;
                        if (isset($indexListCursor->firstBatch)) {
                            /** @var array<mixed> $firstBatch */
                            $firstBatch = $indexListCursor->firstBatch;
                            foreach ($firstBatch as $existingIndex) {
                                $indexArray = $this->client->toArray($existingIndex);

                                if (
                                    (isset($indexArray['name']) && $indexArray['name'] === $id) &&
                                    (! isset($indexArray['buildState']) || $indexArray['buildState'] === 'ready')
                                ) {
                                    return $result;
                                }
                            }
                        }
                    } catch (Exception $error) {
                        if ($retryCount >= $maxRetries - 1) {
                            throw new DatabaseException(
                                'Timeout waiting for index creation: '.$error->getMessage(),
                                $error->getCode(),
                                $error
                            );
                        }
                    }

                    $delay = \min($baseDelay * (2 ** $retryCount), $maxDelay);
                    \usleep((int) $delay);
                    $retryCount++;
                }

                throw new DatabaseException("Index {$id} creation timed out after {$maxRetries} retries");
            }

            return $result;
        } catch (Exception $error) {
            if ($error->getCode() === self::DUPLICATE_KEY || $error->getCode() === self::DUPLICATE_KEY_ON_UPDATE) {
                throw new UniqueException(UniqueException::MESSAGE, $error->getCode(), $error);
            }

            throw $this->processException($error);
        }
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function deleteIndex(string $collection, string $key): bool
    {
        $name = $this->getNamespace().'_'.$this->filter($collection);
        $id = $this->filter($key);
        $this->getClient()->dropIndexes($name, [$id]);

        return true;
    }

    /**
     * @return list<string>
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function getSharedIndexes(string $collection, int|string|null $owner): array
    {
        if (! $this->sharedTables) {
            return [];
        }

        $name = $this->getNamespace().'_'.$this->filter(Database::METADATA);
        $filters = [Storage::UID => $collection, Storage::TENANT => ['$ne' => $owner]];
        $options = $this->getTransactionOptions(['projection' => [Collection::INDEXES => 1], 'batchSize' => self::DEFAULT_BATCH_SIZE]);

        $keys = [];
        try {
            /** @var stdClass $cursor */
            $cursor = $this->client->find($name, $filters, $options)->cursor;
            /** @var array<stdClass> $rows */
            $rows = $cursor->firstBatch ?? [];
            while (true) {
                foreach ($rows as $row) {
                    \array_push($keys, ...self::indexKeys($row->{Collection::INDEXES} ?? null));
                }

                $cursorId = $cursor->id ?? 0;
                $cursorId = \is_scalar($cursorId) ? (int) $cursorId : 0;
                if ($cursorId === 0 || $rows === []) {
                    break;
                }

                /** @var stdClass $cursor */
                $cursor = $this->client->getMore($cursorId, $name, self::DEFAULT_BATCH_SIZE)->cursor;
                /** @var array<stdClass> $rows */
                $rows = $cursor->nextBatch ?? [];
            }
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        return $keys;
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function renameIndex(string $collection, string $old, string $new): bool
    {
        $collection = $this->filter($collection);
        $metadataCollection = new Document([Document::ID => Database::METADATA]);
        $collectionDocument = $this->getDocument($metadataCollection, $collection);
        $old = $this->filter($old);
        $new = $this->filter($new);
        $index = null;
        foreach (self::collectionIndexes($collectionDocument) as $candidate) {
            if ($candidate->key === $old) {
                $index = $candidate;
                break;
            }
        }

        $indexAttributeTypes = [];
        if ($index !== null) {
            $attributes = self::collectionAttributes($collectionDocument);
            foreach ($index->attributes as $indexed) {
                foreach ($attributes as $attribute) {
                    if ($attribute->key === $indexed) {
                        $indexAttributeTypes[$indexed] = $attribute->type->value;
                        break;
                    }
                }
            }
        }

        try {
            if ($index === null) {
                throw new DatabaseException('Index not found: '.$old);
            }
            $deleted = $this->deleteIndex($collection, $old);
            $created = $this->createIndex($collection, $index->withKey($new), $indexAttributeTypes);
        } catch (Exception $e) {
            throw $this->processException($e);
        }

        return $deleted && $created;
    }

    /**
     * @param  Query[]  $queries
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function getDocument(Document $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $filters = [Storage::UID => $id];
        $filters = $this->applyTenantFilter($filters, $collection->getId());

        $options = $this->getTransactionOptions();

        $selections = $this->getAttributeSelections($queries);
        $hasProjection = ! empty($selections) && ! \in_array('*', $selections);

        if ($hasProjection) {
            $options['projection'] = $this->getAttributeProjection($collection, $selections);
        }

        try {
            $findResponse = $this->client->find($name, $filters, $options);
            /** @var \stdClass $findCursor */
            $findCursor = $findResponse->cursor;
            /** @var array<mixed> $result */
            $result = $findCursor->firstBatch;
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        if (empty($result)) {
            return new Document([]);
        }

        $document = $this->documentFromRow($collection, $result[0]);

        // Ensure missing relationship attributes are set to null (MongoDB doesn't store null fields)
        if (! $hasProjection) {
            $this->ensureRelationshipDefaults($collection, $document);
        }

        return $document;
    }

    /**
     * @throws DatabaseException
     */
    private function documentFromRow(Document $collection, mixed $row): Document
    {
        /** @var array<string, mixed>|null $array */
        $array = $this->client->toArray($row);
        $document = Document::fromStorage($this->replaceCharacters('_', '$', $array ?? []));

        return $this->castRead($this->getReadCasts($collection), $this->supports(Capability::DefinedAttributes), $document);
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function createDocument(Document $collection, Document $document): Document
    {
        $this->syncWriteHooks();

        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $sequence = $document->getSequence();

        $document->removeAttribute(Document::SEQUENCE);

        /** @var array<string, mixed> $documentArray */
        $documentArray = (array) $document;
        $record = $this->replaceCharacters('$', '_', $documentArray);
        $record = $this->decorateRow($record, $document);

        if (! empty($sequence)) {
            $record[Storage::SEQUENCE] = $sequence;
        }
        $options = $this->getTransactionOptions();
        $result = $this->insertDocument($name, $this->removeNullKeys($record), $options);
        $result = $this->replaceCharacters('_', '$', $result);
        // in order to keep the original object refrence.
        foreach ($result as $key => $value) {
            $document->setAttribute($key, $value);
        }

        return $document;
    }

    /**
     * @param  array<Document>  $documents
     * @return array<Document>
     *
     * @throws DuplicateException
     * @throws DatabaseException
     */
    #[\Override]
    public function createDocuments(Document $collection, array $documents): array
    {
        $this->syncWriteHooks();

        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $options = $this->getTransactionOptions();
        $records = [];
        $hasSequence = null;
        $documents = \array_values(\array_map(fn ($doc) => clone $doc, $documents));

        foreach ($documents as $document) {
            $sequence = $document->getSequence();

            if ($hasSequence === null) {
                $hasSequence = ! empty($sequence);
            } elseif ($hasSequence == empty($sequence)) {
                throw new DatabaseException('All documents must have an sequence if one is set');
            }

            /** @var array<string, mixed> $documentArr */
            $documentArr = (array) $document;
            $record = $this->replaceCharacters('$', '_', $documentArr);
            $record = $this->decorateRow($record, $document);

            if (! empty($sequence)) {
                $record[Storage::SEQUENCE] = $sequence;
            }

            $records[] = $record;
        }

        // insertMany aborts the txn on any duplicate; upsert + $setOnInsert no-ops instead.
        if ($this->isIgnoringDuplicates()) {
            if (empty($records)) {
                return [];
            }

            $provided = [];
            $sequences = [];
            $updates = [];
            foreach ($records as $index => $record) {
                if (isset($record[Storage::SEQUENCE])) {
                    $provided[] = $record[Storage::SEQUENCE];
                } else {
                    $record[Storage::SEQUENCE] = $this->client->createUuid();
                }
                $sequences[$index] = $record[Storage::SEQUENCE];

                $filter = [Storage::UID => $record[Storage::UID] ?? ''];
                if ($this->sharedTables) {
                    $filter[Storage::TENANT] = $record[Storage::TENANT] ?? $this->getTenant();
                }

                // Filter fields can't reappear in $setOnInsert (mongo path-conflict error).
                $setOnInsert = $record;
                unset($setOnInsert[Storage::UID], $setOnInsert[Storage::TENANT]);

                $updates[] = [
                    'q' => $filter,
                    'u' => $this->client->toObject(['$setOnInsert' => $setOnInsert]),
                    'upsert' => true,
                    'multi' => false,
                    'collation' => self::UID_COLLATION,
                ];
            }

            $stored = $provided === [] ? [] : $this->storedSequences($name, $provided, $options);

            try {
                $this->client->query(\array_merge(['update' => $name, 'updates' => $updates], $options));
            } catch (MongoException $e) {
                throw $this->processException($e);
            }

            $inserted = \array_diff_key($this->storedSequences($name, \array_values($sequences), $options), $stored);

            $created = [];
            foreach ($sequences as $index => $sequence) {
                $key = $this->stringifyIdentifier($sequence);
                if (isset($inserted[$key])) {
                    unset($inserted[$key]);
                    $created[] = $documents[$index];
                }
            }

            return $created;
        }

        try {
            $documents = $this->client->insertMany($name, $records, $options);
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        foreach ($documents as $index => $document) {
            /** @var array<string, mixed> $toArrayResult */
            $toArrayResult = $this->client->toArray($document) ?? [];
            $documents[$index] = $this->replaceCharacters('_', '$', $toArrayResult);
            $documents[$index] = new Document($documents[$index]);
        }

        return $documents;
    }

    /**
     * @throws DuplicateException
     * @throws DatabaseException
     */
    #[\Override]
    public function updateDocument(Document $collection, string $id, Document $document, bool $skipPermissions): Document
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $record = $document->getArrayCopy();
        $record = $this->replaceCharacters('$', '_', $record);

        $filters = [Storage::UID => $id];
        $filters = $this->applyTenantFilter($filters, $collection->getId());

        try {
            unset($record[Storage::SEQUENCE]); // Don't update _id

            $options = $this->getTransactionOptions();

            $pipeline = $this->buildOperatorPipeline($record);
            if ($pipeline !== null) {
                $updated = $this->updateWithPipeline($name, $filters, $pipeline, $options);
            } else {
                $updateQuery = [
                    '$set' => $record,
                ];
                $updated = $this->client->update($name, $filters, $updateQuery, $options);
            }
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        return $document;
    }

    /**
     * @param  array<Document>  $documents
     * @param  array<string, true>  $skipPermissions
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function updateDocuments(Document $collection, Document $updates, array $documents, array $skipPermissions = []): int
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $options = $this->getTransactionOptions();
        $queries = [
            Query::equal(Document::SEQUENCE, \array_map(fn ($document) => $document->getSequence(), $documents)),
        ];

        /** @var array<string, mixed> $filters */
        $filters = $this->buildFilters($queries);
        $filters = $this->applyTenantFilter($filters, $collection->getId());

        $record = $updates->getArrayCopy();
        $record = $this->replaceCharacters('$', '_', $record);

        try {
            $pipeline = $this->buildOperatorPipeline($record);
            if ($pipeline !== null) {
                return $this->updateWithPipeline($name, $filters, $pipeline, $options, multi: true);
            }

            $updateQuery = [
                '$set' => $record,
            ];

            return $this->client->update(
                $name,
                $filters,
                $updateQuery,
                $options,
                multi: true,
            );
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    /**
     * Build an aggregation pipeline update from a record containing operators.
     *
     * @param  array<string, mixed>  $record
     * @return array{0: array{'$set': array<string, mixed>}}|null
     *
     * @throws DatabaseException
     */
    private function buildOperatorPipeline(array $record): ?array
    {
        $hasOperators = false;
        foreach ($record as $value) {
            if ($value instanceof Operator) {
                $hasOperators = true;

                break;
            }
        }

        if (! $hasOperators) {
            return null;
        }

        $set = [];
        foreach ($record as $key => $value) {
            $set[$key] = $value instanceof Operator
                ? $this->getOperatorExpression($value, $key)
                : ['$literal' => $value];
        }

        return [['$set' => $set]];
    }

    /**
     * @param  array<string, mixed>  $filters
     * @param  array<int, array<string, mixed>>  $pipeline
     * @param  array<string, mixed>  $options
     *
     * @throws MongoException
     */
    private function updateWithPipeline(
        string $collection,
        array $filters,
        array $pipeline,
        array $options = [],
        bool $multi = false,
    ): int {
        $command = [
            'update' => $collection,
            'updates' => [[
                'q' => $this->client->toObject($filters),
                'u' => $pipeline,
                'multi' => $multi,
                'upsert' => false,
            ]],
        ];

        if (isset($options['session'])) {
            $command['session'] = $options['session'];
        }

        $result = $this->client->query($command);

        return \is_int($result) ? $result : 0;
    }

    /**
     * @param  array<int, array{filter: array<string, mixed>, update: array<mixed>}>  $operations
     * @param  array<string, mixed>  $options
     *
     * @throws MongoException
     */
    private function executeUpsert(string $collection, array $operations, array $options = []): int
    {
        $updates = [];
        foreach ($operations as $operation) {
            $updates[] = [
                'q' => $this->client->toObject($operation['filter']),
                'u' => $operation['update'],
                'upsert' => true,
                'multi' => false,
            ];
        }

        $result = $this->client->query(\array_merge([
            'update' => $collection,
            'updates' => $updates,
        ], $options));

        return \is_int($result) ? $result : 0;
    }

    /**
     * @throws DatabaseException
     */
    private function getOperatorExpression(Operator $operator, string $field): mixed
    {
        $reference = '$'.$field;
        $method = $operator->getMethod();
        $values = $operator->getValues();

        switch ($method) {
            case OperatorType::Increment:
                $expression = ['$add' => [['$ifNull' => [$reference, 0]], $values[0] ?? 1]];
                if (isset($values[1])) {
                    $expression = ['$cond' => [['$lte' => [$expression, $values[1]]], $expression, ['$ifNull' => [$reference, 0]]]];
                }

                return $expression;

            case OperatorType::Decrement:
                $expression = ['$subtract' => [['$ifNull' => [$reference, 0]], $values[0] ?? 1]];
                if (isset($values[1])) {
                    $expression = ['$cond' => [['$gte' => [$expression, $values[1]]], $expression, ['$ifNull' => [$reference, 0]]]];
                }

                return $expression;

            case OperatorType::Multiply:
                $expression = ['$multiply' => [['$ifNull' => [$reference, 0]], $values[0] ?? 1]];
                if (isset($values[1])) {
                    $expression = ['$cond' => [['$lte' => [$expression, $values[1]]], $expression, ['$ifNull' => [$reference, 0]]]];
                }

                return $expression;

            case OperatorType::Divide:
                $expression = ['$divide' => [['$ifNull' => [$reference, 0]], $values[0]]];
                if (isset($values[1])) {
                    $expression = ['$cond' => [['$gte' => [$expression, $values[1]]], $expression, ['$ifNull' => [$reference, 0]]]];
                }

                return $expression;

            case OperatorType::Modulo:
                return ['$mod' => [['$ifNull' => [$reference, 0]], $values[0]]];

            case OperatorType::Power:
                $base = ['$ifNull' => [$reference, 0]];
                $exponent = $this->getNumericOperand($values, 0, 1, $method);
                $expression = ['$pow' => [$base, $exponent]];
                if (isset($values[1])) {
                    $expression = ['$cond' => [['$lte' => [$expression, $values[1]]], $expression, $base]];
                    $guards = [];
                    if ($exponent < 0) {
                        $guards[] = ['$eq' => [$base, 0]];
                    }
                    if (\floor($exponent) != $exponent) {
                        $guards[] = ['$lt' => [$base, 0]];
                    }
                    if (! empty($guards)) {
                        $undefined = \count($guards) === 1 ? $guards[0] : ['$or' => $guards];
                        $expression = ['$cond' => [$undefined, $base, $expression]];
                    }
                }

                return $expression;

            case OperatorType::StringConcat:
                return ['$concat' => [['$ifNull' => [$reference, '']], ['$literal' => $values[0] ?? '']]];

            case OperatorType::StringReplace:
                if (($values[0] ?? '') === '') {
                    return ['$ifNull' => [$reference, '']];
                }

                return ['$replaceAll' => [
                    'input' => ['$ifNull' => [$reference, '']],
                    'find' => ['$literal' => $values[0]],
                    'replacement' => ['$literal' => $values[1] ?? ''],
                ]];

            case OperatorType::Toggle:
                return ['$not' => [['$ifNull' => [$reference, false]]]];

            case OperatorType::ArrayAppend:
                return ['$concatArrays' => [['$ifNull' => [$reference, []]], ['$literal' => \array_values($values)]]];

            case OperatorType::ArrayPrepend:
                return ['$concatArrays' => [['$literal' => \array_values($values)], ['$ifNull' => [$reference, []]]]];

            case OperatorType::ArrayInsert:
                $index = $this->getIntegerOperand($values, 0, 0, $method);
                $value = $values[1] ?? null;
                $size = ['$size' => '$$array'];
                $before = ['$cond' => [['$lte' => [$index, 0]], [], ['$slice' => ['$$array', $index]]]];
                $after = ['$cond' => [['$gte' => [$index, $size]], [], ['$slice' => ['$$array', ['$subtract' => [$index, $size]]]]]];

                return ['$let' => [
                    'vars' => ['array' => ['$ifNull' => [$reference, []]]],
                    'in' => ['$concatArrays' => [$before, ['$literal' => [$value]], $after]],
                ]];

            case OperatorType::ArrayRemove:
                return ['$filter' => [
                    'input' => ['$ifNull' => [$reference, []]],
                    'cond' => ['$ne' => ['$$this', ['$literal' => $values[0] ?? null]]],
                ]];

            case OperatorType::ArrayUnique:
                return ['$reduce' => [
                    'input' => ['$ifNull' => [$reference, []]],
                    'initialValue' => [],
                    'in' => ['$cond' => [
                        ['$in' => ['$$this', '$$value']],
                        '$$value',
                        ['$concatArrays' => ['$$value', ['$$this']]],
                    ]],
                ]];

            case OperatorType::ArrayIntersect:
                return ['$filter' => [
                    'input' => ['$ifNull' => [$reference, []]],
                    'cond' => ['$in' => ['$$this', ['$literal' => \array_values($values)]]],
                ]];

            case OperatorType::ArrayDiff:
                return ['$filter' => [
                    'input' => ['$ifNull' => [$reference, []]],
                    'cond' => ['$not' => [['$in' => ['$$this', ['$literal' => \array_values($values)]]]]],
                ]];

            case OperatorType::ArrayFilter:
                return ['$filter' => [
                    'input' => ['$ifNull' => [$reference, []]],
                    'cond' => $this->getArrayFilterCondition($this->getStringOperand($values, 0, '', $method), $values[1] ?? null),
                ]];

            case OperatorType::DateAddDays:
                return ['$dateAdd' => [
                    'startDate' => ['$ifNull' => [$reference, '$$NOW']],
                    'unit' => 'day',
                    'amount' => $this->getIntegerOperand($values, 0, 0, $method),
                ]];

            case OperatorType::DateSubDays:
                return ['$dateSubtract' => [
                    'startDate' => ['$ifNull' => [$reference, '$$NOW']],
                    'unit' => 'day',
                    'amount' => $this->getIntegerOperand($values, 0, 0, $method),
                ]];

            case OperatorType::DateSetNow:
                return '$$NOW';
        }
    }

    /**
     * @param  array<mixed>  $values
     *
     * @throws DatabaseException
     */
    private function getNumericOperand(array $values, int $offset, int|float $default, OperatorType $method): int|float
    {
        $value = $values[$offset] ?? $default;
        if (! \is_int($value) && ! \is_float($value)) {
            throw new DatabaseException('Invalid numeric operand for operator '.$method->value);
        }

        return $value;
    }

    /**
     * @param  array<mixed>  $values
     *
     * @throws DatabaseException
     */
    private function getIntegerOperand(array $values, int $offset, int $default, OperatorType $method): int
    {
        $value = $values[$offset] ?? $default;
        if (! \is_int($value)) {
            throw new DatabaseException('Invalid integer operand for operator '.$method->value);
        }

        return $value;
    }

    /**
     * @param  array<mixed>  $values
     *
     * @throws DatabaseException
     */
    private function getStringOperand(array $values, int $offset, string $default, OperatorType $method): string
    {
        $value = $values[$offset] ?? $default;
        if (! \is_string($value)) {
            throw new DatabaseException('Invalid string operand for operator '.$method->value);
        }

        return $value;
    }

    /**
     * @return array<string, mixed>
     */
    private function getArrayFilterCondition(string $condition, mixed $compare): array
    {
        $value = ['$literal' => $compare];

        return match ($condition) {
            'equal' => ['$eq' => ['$$this', $value]],
            'notEqual' => ['$ne' => ['$$this', $value]],
            'greaterThan' => ['$gt' => ['$$this', $value]],
            'greaterThanEqual' => ['$gte' => ['$$this', $value]],
            'lessThan' => ['$lt' => ['$$this', $value]],
            'lessThanEqual' => ['$lte' => ['$$this', $value]],
            'isNull' => ['$eq' => ['$$this', null]],
            'isNotNull' => ['$ne' => ['$$this', null]],
            default => ['$literal' => true],
        };
    }

    /**
     * @throws DatabaseException
     */
    #[\Override]
    public function upsertDocument(Document $collection, Change $change): Document
    {
        return $this->upsertDocuments($collection, [$change])[0];
    }

    /**
     * @param  array<Change>  $changes
     * @return array<Document>
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function upsertDocuments(Document $collection, array $changes, ?string $increase = null): array
    {
        if ($changes === []) {
            return [];
        }

        $this->syncWriteHooks();

        try {
            $name = $this->getNamespace().'_'.$this->filter($collection->getId());
            $attribute = $this->filter($increase ?? '');

            $operations = [];
            $hasPipeline = false;
            foreach ($changes as $change) {
                $document = $change->new;
                $oldDocument = $change->old;
                /** @var array<string, mixed> $attributes */
                $attributes = $document->getAttributes();
                $attributes[Storage::UID] = $document->getId();
                $attributes[Storage::CREATED_AT] = $document[Document::CREATED_AT];
                $attributes[Storage::UPDATED_AT] = $document[Document::UPDATED_AT];
                $attributes[Storage::PERMISSIONS] = $document->getPermissions();

                if (! empty($document->getSequence())) {
                    $attributes[Storage::SEQUENCE] = $document->getSequence();
                }

                $filters = [Storage::UID => $document->getId()];
                $sequence = null;
                if ($oldDocument->isEmpty()) {
                    // Every stored document has an id, so the create never matches one: it inserts, seeded with the
                    // sequence, and fails on the unique id or sequence of a document another writer created first
                    $sequence = $document->getSequence() ?: $this->client->createUuid();
                    $filters = [Storage::SEQUENCE => $sequence, Storage::UID => ['$exists' => false]];
                }

                if ($this->sharedTables) {
                    $tenant = $document->getTenant() ?? $this->getTenant();
                    $attributes[Storage::TENANT] = $tenant;
                    $filters[Storage::TENANT] = $this->getTenantFilters($collection->getId(), [$tenant]);
                }

                $record = $this->replaceCharacters('$', '_', $attributes);
                $record = $this->decorateRow($record, $document);

                unset($record[Storage::SEQUENCE]); // Don't update _id

                $unsetFields = $this->getUpsertAttributeRemovals($oldDocument, $document, $record);

                if (! empty($attribute)) {
                    $attributeValue = $record[$attribute] ?? 0;

                    // Remove the attribute from $set since we're incrementing it
                    // it is requierd to mimic the behaver of SQL on duplicate key update
                    unset($record[$attribute]);

                    unset($unsetFields[$attribute]);

                    $update = [
                        '$inc' => [$attribute => $attributeValue],
                        '$set' => $record,
                    ];

                    if (! empty($unsetFields)) {
                        $update['$unset'] = $unsetFields;
                    }
                } else {
                    $pipeline = $this->buildOperatorPipeline($record);
                    if ($pipeline !== null) {
                        $set = $pipeline[0]['$set'];
                        if ($sequence === null && empty($document->getSequence())) {
                            $set[Storage::SEQUENCE] = ['$ifNull' => ['$' . Storage::SEQUENCE, $this->client->createUuid()]];
                        }

                        $update = [['$set' => $set]];
                        if (! empty($unsetFields)) {
                            $update[] = ['$unset' => \array_keys($unsetFields)];
                        }
                        $hasPipeline = true;
                    } else {
                        $update = [
                            '$set' => $record,
                        ];

                        if (! empty($unsetFields)) {
                            $update['$unset'] = $unsetFields;
                        }

                        if ($sequence === null && empty($document->getSequence())) {
                            $update['$setOnInsert'] = [
                                Storage::SEQUENCE => $this->client->createUuid(),
                            ];
                        }
                    }
                }

                $operations[] = [
                    'filter' => $filters,
                    'update' => $update,
                ];
            }

            $options = $this->getTransactionOptions();

            if ($hasPipeline) {
                $this->executeUpsert($name, $operations, $options);
            } else {
                $this->client->upsert(
                    $name,
                    $operations,
                    options: $options
                );
            }
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        return \array_map(static fn (Change $change): Document => $change->new, $changes);
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function deleteDocument(Document $collection, string $id): bool
    {
        $collectionId = $collection->getId();
        $name = $this->getNamespace().'_'.$this->filter($collectionId);

        $filters = [Storage::UID => $id];
        $filters = $this->applyTenantFilter($filters, $collectionId);

        $options = $this->getTransactionOptions();
        $result = $this->client->delete($name, $filters, 1, [], $options);

        return (bool) $result;
    }

    /**
     * Deletes only the rows that match every one of the deletionFilters().
     *
     * @param  array<string>  $sequences
     * @param  array<string>  $permissionIds
     *
     * @throws DatabaseException
     */
    #[\Override]
    public function deleteDocuments(Document $collection, array $sequences, array $permissionIds): int
    {
        $collectionId = $collection->getId();
        $name = $this->getNamespace().'_'.$this->filter($collectionId);

        /** @var array<string, mixed> $filters */
        $filters = $this->buildFilters([new Query(Method::Equal, Storage::SEQUENCE, $sequences)]);
        $filters = $this->applyTenantFilter($filters, $collectionId);

        $queries = \array_map(static fn (Query $query): Query => clone $query, $this->deletionFilters());
        $this->escapeQueryAttributes($collection, $queries);
        $matching = $this->buildFilters($queries);
        if ($matching !== []) {
            $filters = ['$and' => [$filters, $matching]];
        }

        $filters = $this->replaceInternalIdsKeys($filters, '$', '_', $this->operators);

        $options = $this->getTransactionOptions();

        try {
            return $this->client->delete(
                collection: $name,
                filters: $filters,
                limit: 0,
                options: $options
            );
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    /**
     * @throws DatabaseException
     * @throws MongoException
     * @throws Exception
     */
    #[\Override]
    public function increaseDocumentAttribute(Document $collection, string $id, string $attribute, int|float|string $value, string $updatedAt, int|float|string|null $min = null, int|float|string|null $max = null): bool
    {
        $collectionId = $collection->getId();
        $value = $this->normalizeAtomicNumber($value, 'value');
        $min = $min === null ? null : $this->normalizeAtomicNumber($min, 'minimum');
        $max = $max === null ? null : $this->normalizeAtomicNumber($max, 'maximum');

        $attribute = $this->filter($attribute);
        $current = ['$ifNull' => ['$'.$attribute, 0]];
        $filters = [Storage::UID => $id];
        $filters = $this->applyTenantFilter($filters, $collectionId);

        $bounds = [];
        if ($max !== null) {
            $bounds[] = ['$lte' => [$current, $max]];
        }
        if ($min !== null) {
            $bounds[] = ['$gte' => [$current, $min]];
        }
        if ($bounds !== []) {
            $filters['$expr'] = \count($bounds) === 1 ? $bounds[0] : ['$and' => $bounds];
        }

        $pipeline = [['$set' => [
            $attribute => ['$add' => [$current, $value]],
            Storage::UPDATED_AT => ['$literal' => $this->toMongoDatetime($updatedAt)],
        ]]];

        try {
            return $this->updateWithPipeline(
                $this->getNamespace().'_'.$this->filter($collectionId),
                $filters,
                $pipeline,
                $this->getTransactionOptions(),
            ) > 0;
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    private function normalizeAtomicNumber(int|float|string $value, string $name): int|float
    {
        if (! \is_string($value)) {
            return $value;
        }
        if (! BigInt::fitsPhpInt($value)) {
            throw new TypeException("MongoDB cannot safely apply {$name} outside the signed 64-bit integer range.");
        }

        return (int) $value;
    }

    /**
     * @param  array<Query>  $queries
     * @param  array<string>  $orderAttributes
     * @param  array<OrderDirection>  $orderTypes
     * @param  array<string, mixed>  $cursor
     * @return array<Document>
     *
     * @throws Exception
     * @throws TimeoutException
     */
    #[\Override]
    public function find(Document $collection, array $queries = [], ?int $limit = 25, ?int $offset = null, array $orderAttributes = [], array $orderTypes = [], array $cursor = [], CursorDirection $cursorDirection = CursorDirection::After, PermissionType $forPermission = PermissionType::Read, bool $forUpdate = false): array
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());
        $queries = array_map(fn ($query) => clone $query, $queries);

        // Escape query attribute names that contain dots and match collection attributes
        // (to distinguish from nested object paths like profile.level1.value)
        $this->escapeQueryAttributes($collection, $queries);

        /** @var array<string, mixed> $filters */
        $filters = $this->buildFilters($queries);
        $filters = $this->applyReadFilters($filters, $collection->getId(), $forPermission);

        $options = [];

        if (! \is_null($limit)) {
            $options['limit'] = $limit;
        }
        if (! \is_null($offset)) {
            $options['skip'] = $offset;
        }

        if ($this->timeout) {
            $options['maxTimeMS'] = $this->timeout;
        }

        $selections = $this->getAttributeSelections($queries);
        $hasProjection = ! empty($selections) && ! \in_array('*', $selections);
        if ($hasProjection) {
            $options['projection'] = $this->getAttributeProjection($collection, $selections);
        }

        $options = $this->getTransactionOptions($options);

        $orFilters = [];
        /** @var array<string, int> $sortOptions */
        $sortOptions = [];

        foreach ($orderAttributes as $i => $originalAttribute) {
            $attribute = $this->getInternalKeyForAttribute($originalAttribute);
            $attribute = $this->filter($attribute);

            $orderType = $orderTypes[$i] ?? OrderDirection::Asc;
            $direction = $orderType;

            if ($cursorDirection === CursorDirection::Before) {
                $direction = ($direction === OrderDirection::Asc)
                    ? OrderDirection::Desc
                    : OrderDirection::Asc;
            }

            $sortOptions[$attribute] = $this->getOrder($direction);
            $options['sort'] = $sortOptions;

            $operator = $cursorDirection === CursorDirection::After
                ? ($orderType === OrderDirection::Desc ? Method::LessThan : Method::GreaterThan)
                : ($orderType === OrderDirection::Desc ? Method::GreaterThan : Method::LessThan);

            $operator = $this->getQueryOperator($operator);

            if (! empty($cursor)) {

                $andConditions = [];
                for ($j = 0; $j < $i; $j++) {
                    $originalPrev = $orderAttributes[$j];
                    $prevAttr = $this->filter($this->getInternalKeyForAttribute($originalPrev));
                    $tmp = $cursor[$originalPrev];
                    $andConditions[] = [
                        $prevAttr => $tmp,
                    ];
                }

                $tmp = $cursor[$originalAttribute];

                if ($originalAttribute === Document::SEQUENCE) {
                    if (count($orderAttributes) === 1) {
                        $filters[$attribute] = [
                            $operator => $tmp,
                        ];
                        break;
                    }
                }

                $andConditions[] = [
                    $attribute => [
                        $operator => $tmp,
                    ],
                ];

                $orFilters[] = [
                    '$and' => $andConditions,
                ];
            }
        }

        if (! empty($orFilters)) {
            $filters['$or'] = $orFilters;
        }

        /** @var array<string, mixed> $filters */
        $filters = $this->replaceInternalIdsKeys($filters, '$', '_', $this->operators);

        $found = [];
        /** @var int|null $cursorId */
        $cursorId = null;

        try {
            $options['batchSize'] = self::DEFAULT_BATCH_SIZE;

            $response = $this->client->find($name, $filters, $options);
            /** @var \stdClass $responseCursorFind */
            $responseCursorFind = $response->cursor;
            /** @var array<mixed> $results */
            $results = $responseCursorFind->firstBatch ?? [];
            foreach ($results as $result) {
                /** @var array<string, mixed> $resultCast */
                $resultCast = (array) $result;
                $record = $this->replaceCharacters('_', '$', $resultCast);
                /** @var array<string, mixed> $convertedRecord */
                $convertedRecord = $this->convertStdClassToArray($record);
                $found[] = Document::fromStorage($convertedRecord);
            }

            if (isset($responseCursorFind->id)) {
                /** @var mixed $responseCursorFindId */
                $responseCursorFindId = $responseCursorFind->id;
                $cursorId = \is_int($responseCursorFindId) ? $responseCursorFindId : (\is_scalar($responseCursorFindId) ? (int) $responseCursorFindId : null);
                if ($cursorId === 0) {
                    $cursorId = null;
                }
            } else {
                $cursorId = null;
            }

            while ($cursorId !== null) {
                $moreResponse = $this->client->getMore($cursorId, $name, self::DEFAULT_BATCH_SIZE);
                /** @var \stdClass $moreCursorFind */
                $moreCursorFind = $moreResponse->cursor;
                /** @var array<mixed> $moreResults */
                $moreResults = $moreCursorFind->nextBatch ?? [];

                if (empty($moreResults)) {
                    break;
                }

                foreach ($moreResults as $result) {
                    /** @var array<string, mixed> $resultCast */
                    $resultCast = (array) $result;
                    $record = $this->replaceCharacters('_', '$', $resultCast);
                    /** @var array<string, mixed> $convertedRecord */
                    $convertedRecord = $this->convertStdClassToArray($record);
                    $found[] = Document::fromStorage($convertedRecord);
                }

                if (isset($moreCursorFind->id)) {
                    /** @var mixed $moreCursorFindId */
                    $moreCursorFindId = $moreCursorFind->id;
                    $cursorId = \is_int($moreCursorFindId) ? $moreCursorFindId : (\is_scalar($moreCursorFindId) ? (int) $moreCursorFindId : null);
                    if ($cursorId === 0) {
                        $cursorId = null;
                    }
                } else {
                    $cursorId = null;
                }
            }
        } catch (MongoException $e) {
            throw $this->processException($e);
        } finally {
            // Ensure cursor is killed if still active to prevent resource leak
            if (isset($cursorId) && $cursorId !== 0) {
                try {
                    $this->client->query([
                        'killCursors' => $name,
                        'cursors' => [$cursorId],
                    ]);
                } catch (Exception $e) {
                    // Ignore errors during cursor cleanup
                }
            }
        }

        if ($cursorDirection === CursorDirection::Before) {
            $found = array_reverse($found);
        }

        // Ensure missing relationship attributes are set to null (MongoDB doesn't store null fields)
        if (! $hasProjection) {
            foreach ($found as $document) {
                $this->ensureRelationshipDefaults($collection, $document);
            }
        }

        return $found;
    }

    /**
     * @param  array<Query>  $queries
     *
     * @throws Exception
     */
    #[\Override]
    public function count(Document $collection, array $queries = [], ?int $max = null): int
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $queries = array_map(fn ($query) => clone $query, $queries);

        $this->escapeQueryAttributes($collection, $queries);

        $filters = [];
        $options = [];

        if (! \is_null($max) && $max > 0) {
            $options['limit'] = $max;
        }

        if ($this->timeout) {
            $options['maxTimeMS'] = $this->timeout;
        }

        /** @var array<string, mixed> $filters */
        $filters = $this->buildFilters($queries);
        $filters = $this->applyReadFilters($filters, $collection->getId(), PermissionType::Read);

        /**
         * Use MongoDB aggregation pipeline for accurate counting
         * Accuracy and Sharded Clusters
         * "On a sharded cluster, the count command when run without a query predicate can result in an inaccurate
         * count if orphaned documents exist or if a chunk migration is in progress.
         * To avoid these situations, on a sharded cluster, use the db.collection.aggregate() method"
         * https://www.mongodb.com/docs/manual/reference/command/count/#response
         **/
        $options = $this->getTransactionOptions();

        if ($this->timeout) {
            $options['maxTimeMS'] = $this->timeout;
        }

        $pipeline = [];

        if (! empty($filters)) {
            $pipeline[] = ['$match' => $this->client->toObject($filters)];
        }

        if (! \is_null($max) && $max > 0) {
            $pipeline[] = ['$limit' => $max];
        }

        // Use $group and $sum when limit is specified, $count when no limit
        // Note: $count stage doesn't works well with $limit in the same pipeline
        // When limit is specified, we need to use $group + $sum to count the limited documents
        if (! \is_null($max) && $max > 0) {
            $pipeline[] = [
                '$group' => [
                    Storage::SEQUENCE => null,
                    'total' => ['$sum' => 1]],
            ];
        } else {
            // When no limit is passed, use $count for better performance
            $pipeline[] = [
                '$count' => 'total',
            ];
        }

        try {

            $result = $this->client->aggregate($name, $pipeline, $options);

            // Aggregation returns stdClass with cursor property containing firstBatch
            if (isset($result->cursor)) {
                /** @var \stdClass $aggCursor */
                $aggCursor = $result->cursor;
                if (! empty($aggCursor->firstBatch)) {
                    /** @var array<mixed> $aggFirstBatch */
                    $aggFirstBatch = $aggCursor->firstBatch;
                    /** @var \stdClass $firstResult */
                    $firstResult = $aggFirstBatch[0];

                    // Handle both $count and $group response formats
                    if (isset($firstResult->total)) {
                        /** @var mixed $totalVal */
                        $totalVal = $firstResult->total;
                        return \is_int($totalVal) ? $totalVal : (\is_numeric($totalVal) ? (int) $totalVal : 0);
                    }
                }
            }

            return 0;
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    /**
     * @param  array<Query>  $queries
     *
     * @throws Exception
     */
    #[\Override]
    public function sum(Document $collection, string $attribute, array $queries = [], ?int $max = null): float|int
    {
        $name = $this->getNamespace().'_'.$this->filter($collection->getId());

        $queries = array_map(fn ($query) => clone $query, $queries);
        $this->escapeQueryAttributes($collection, $queries);
        $field = $this->getEscapedAttributes($collection)[$attribute] ?? $attribute;

        /** @var array<string, mixed> $filters */
        $filters = $this->buildFilters($queries);
        $filters = $this->applyReadFilters($filters, $collection->getId(), PermissionType::Read);

        $pipeline = [];
        if (! empty($filters)) {
            $pipeline[] = ['$match' => $filters];
        }
        if (! empty($max)) {
            $pipeline[] = ['$limit' => $max];
        }
        $pipeline[] = [
            '$group' => [
                Storage::SEQUENCE => null,
                'total' => ['$sum' => '$'.$field],
            ],
        ];

        $options = $this->getTransactionOptions();

        if ($this->timeout) {
            $options['maxTimeMS'] = $this->timeout;
        }

        try {
            $sumResult = $this->client->aggregate($name, $pipeline, $options);
            /** @var \stdClass $sumCursor */
            $sumCursor = $sumResult->cursor;
            /** @var array<mixed> $sumFirstBatch */
            $sumFirstBatch = $sumCursor->firstBatch;
            if (empty($sumFirstBatch)) {
                return 0;
            }
            /** @var \stdClass $sumFirstResult */
            $sumFirstResult = $sumFirstBatch[0];
            if (! isset($sumFirstResult->total)) {
                return 0;
            }
            /** @var mixed $sumTotal */
            $sumTotal = $sumFirstResult->total;
            if (\is_float($sumTotal) && $this->sumsIntegers($collection, $attribute)) {
                throw new LimitException('Value out of range');
            }
            if (\is_int($sumTotal) || \is_float($sumTotal)) {
                return $sumTotal;
            }

            return \is_numeric($sumTotal) ? (int) $sumTotal : 0;
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    /**
     * MongoDB sums integers into a long, and into a double only when the sum does not fit one.
     */
    private function sumsIntegers(Document $collection, string $attribute): bool
    {
        $definitions = $collection->getAttribute('attributes', []);
        foreach (\is_array($definitions) ? $definitions : [] as $definition) {
            if ($definition instanceof Document && $definition->getId() === $attribute) {
                return \in_array($definition->getAttribute('type'), [Attribute::storedType(ColumnType::Integer), Attribute::storedType(ColumnType::BigInteger)], true);
            }
        }

        return false;
    }

    /**
     * @param  array<Document>  $documents
     * @return array<Document>
     *
     * @throws DatabaseException
     * @throws MongoException
     */
    #[\Override]
    public function getSequences(Document $collection, array $documents): array
    {
        $collectionId = $collection->getId();
        $documentIds = [];
        $documentTenants = [];
        foreach ($documents as $document) {
            if (empty($document->getSequence())) {
                $documentIds[] = $document->getId();

                if ($this->sharedTables) {
                    $documentTenants[] = $document->getTenant() ?? $this->getTenant();
                }
            }
        }

        if (empty($documentIds)) {
            return $documents;
        }

        $sequences = [];
        $name = $this->getNamespace().'_'.$this->filter($collectionId);

        $filters = [Storage::UID => ['$in' => \array_values(\array_unique($documentIds))]];

        if ($this->sharedTables) {
            $filters[Storage::TENANT] = $this->getTenantFilters($collectionId, \array_values(\array_unique($documentTenants)));
        }
        try {
            $options = [
                'projection' => [Storage::UID => 1, Storage::SEQUENCE => 1, Storage::TENANT => 1],
                'batchSize' => self::DEFAULT_BATCH_SIZE,
            ];

            $options = $this->getTransactionOptions($options);
            $response = $this->client->find($name, $filters, $options);
            /** @var \stdClass $responseCursor */
            $responseCursor = $response->cursor;
            /** @var array<\stdClass> $results */
            $results = $responseCursor->firstBatch ?? [];

            $this->collectSequences($results, $sequences);

            /** @var int|null $cursorId */
            $cursorId = null;
            if (isset($responseCursor->id)) {
                /** @var mixed $rcId */
                $rcId = $responseCursor->id;
                $cursorId = \is_int($rcId) ? $rcId : (\is_scalar($rcId) ? (int) $rcId : null);
                if ($cursorId === 0) {
                    $cursorId = null;
                }
            }

            while ($cursorId !== null) {
                $moreResponse = $this->client->getMore($cursorId, $name, self::DEFAULT_BATCH_SIZE);
                /** @var \stdClass $moreCursor */
                $moreCursor = $moreResponse->cursor;
                /** @var array<\stdClass> $moreResults */
                $moreResults = $moreCursor->nextBatch ?? [];

                if (empty($moreResults)) {
                    break;
                }

                $this->collectSequences($moreResults, $sequences);

                if (isset($moreCursor->id)) {
                    /** @var mixed $moreCursorIdVal */
                    $moreCursorIdVal = $moreCursor->id;
                    $cursorId = \is_int($moreCursorIdVal) ? $moreCursorIdVal : (\is_scalar($moreCursorIdVal) ? (int) $moreCursorIdVal : null);
                    if ($cursorId === 0) {
                        $cursorId = null;
                    }
                } else {
                    $cursorId = null;
                }
            }
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        foreach ($documents as $document) {
            $tenant = $this->sharedTables ? ($document->getTenant() ?? $this->getTenant()) : null;
            $key = $this->sequenceKey($tenant, $document->getId());
            if (isset($sequences[$key])) {
                $document[Document::SEQUENCE] = $sequences[$key];
            }
        }

        return $documents;
    }

    /**
     * Which of the given `_id`s are stored. An upsert that matched a stored document leaves the `_id` it would have
     * inserted absent, so reading them back after the upserts tells which documents they inserted.
     *
     * @param  list<mixed>  $sequences
     * @param  array<string, mixed>  $options
     * @return array<string, true>
     *
     * @throws DatabaseException
     */
    private function storedSequences(string $name, array $sequences, array $options): array
    {
        try {
            $response = $this->client->find($name, [Storage::SEQUENCE => ['$in' => $sequences]], \array_merge($options, [
                'projection' => [Storage::SEQUENCE => 1],
                'batchSize' => \count($sequences) + 1,
                'singleBatch' => true,
            ]));
        } catch (MongoException $e) {
            throw $this->processException($e);
        }

        /** @var \stdClass $cursor */
        $cursor = $response->cursor;
        /** @var array<\stdClass> $rows */
        $rows = $cursor->firstBatch ?? [];

        $stored = [];
        foreach ($rows as $row) {
            $stored[$this->stringifyIdentifier($row->{Storage::SEQUENCE} ?? null)] = true;
        }

        return $stored;
    }

    /**
     * @param  array<\stdClass>  $rows
     * @param  array<string, string>  $sequences
     */
    private function collectSequences(array $rows, array &$sequences): void
    {
        foreach ($rows as $row) {
            $tenant = $this->sharedTables ? ($row->{Storage::TENANT} ?? null) : null;
            $key = $this->sequenceKey($tenant, $this->stringifyIdentifier($row->{Storage::UID} ?? null));
            $sequences[$key] = $this->stringifyIdentifier($row->{Storage::SEQUENCE} ?? null);
        }
    }

    /**
     * `_uid` is unique only per tenant under shared tables, so a batch spanning tenants
     * must match each row back to the document of the same tenant.
     */
    private function sequenceKey(mixed $tenant, string $id): string
    {
        $tenant = $tenant === null ? '' : $this->stringifyIdentifier($tenant);

        return $tenant."\0".$id;
    }

    /**
     * Collections hold any number of attributes and documents of any width, so both caps are 0.
     */
    #[\Override]
    public function limits(): Limits
    {
        return $this->limits ??= new Limits(
            string: 2147483647,
            varchar: 2147483647,
            integer: 4294967295,
            bigInteger: Database::MAX_BIG_INT,
            attributes: 0,
            indexes: 64,
            defaultAttributes: \count(Database::internalAttributesFor(true)),
            defaultIndexes: \count(Database::INTERNAL_INDEXES),
            indexLength: 1024,
            uidLength: 255,
            documentSize: 0,
            minDateTime: new NativeDateTime('-9999-01-01 00:00:00'),
            maxDateTime: new NativeDateTime(self::MAX_DATETIME),
            idType: ColumnType::Uuid7,
            keywords: [],
            internalIndexKeys: [],
        );
    }

    #[\Override]
    public function getCountOfAttributes(Document $collection): int
    {
        return \count(self::collectionAttributes($collection)) + $this->limits()->defaultAttributes;
    }

    #[\Override]
    public function getCountOfIndexes(Document $collection): int
    {
        return \count(self::collectionIndexes($collection)) + $this->limits()->defaultIndexes;
    }

    /**
     * Estimate maximum number of bytes required to store a document in $collection.
     * Byte requirement varies based on column type and size.
     * Needed to satisfy MariaDB/MySQL row width limit.
     * Return 0 when no restrictions apply to row width
     */
    #[\Override]
    public function getAttributeWidth(Document $collection): int
    {
        return 0;
    }

    /**
     * @throws DatabaseException
     */
    #[\Override]
    public function getSizeOfCollection(string $collection): int
    {
        $namespace = $this->getNamespace();
        $collection = $this->filter($collection);
        $collection = $namespace.'_'.$collection;

        $command = [
            'collStats' => $collection,
            'scale' => 1,
        ];

        try {
            /** @var \stdClass $result */
            $result = $this->getClient()->query($command);
            if (isset($result->totalSize)) {
                /** @var mixed $totalSizeVal */
                $totalSizeVal = $result->totalSize;
                return \is_int($totalSizeVal) ? $totalSizeVal : (\is_numeric($totalSizeVal) ? (int) $totalSizeVal : 0);
            } else {
                throw new DatabaseException('No size found');
            }
        } catch (Exception $e) {
            throw new DatabaseException('Failed to get collection size: '.$e->getMessage());
        }
    }

    /**
     * @throws DatabaseException
     */
    #[\Override]
    public function getSizeOfCollectionOnDisk(string $collection): int
    {
        return $this->getSizeOfCollection($collection);
    }

    /**
     * @param  array<int|string|null>  $tenants
     * @return int|string|null|array<string, array<int|string|null>>
     */
    protected function getTenantFilters(
        string $collection,
        array $tenants = [],
    ): int|string|null|array {
        if (! $this->sharedTables) {
            return null;
        }

        /** @var array<int|string|null> $values */
        $values = [];

        if (\count($tenants) === 0) {
            $tenant = $this->getTenant();
            if ($tenant !== null) {
                $values[] = $tenant;
            }
        } else {
            for ($index = 0; $index < \count($tenants); $index++) {
                $values[] = $tenants[$index];
            }
        }

        if ($collection === Database::METADATA && !empty($values)) {
            // Include both tenant-specific and tenant-null documents for metadata collections
            // by returning the $in filter which covers tenant documents
            // (null tenant docs are accessible to all tenants for metadata)
            return ['$in' => [...$values, null]];
        }

        if (empty($values)) {
            return null;
        }

        if (\count($values) === 1) {
            return $values[0];
        }

        return ['$in' => $values];
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function castBefore(Document $collection, Document $document): Document
    {
        if ($document->isEmpty()) {
            return $document;
        }

        foreach (self::collectionAttributesWithInternal($collection) as $attribute) {
            $key = $attribute->key;
            $type = $attribute->type;
            $array = $attribute->array;

            $value = $document->getAttribute($key);
            if (is_null($value)) {
                continue;
            }

            if (Operator::isOperator($value)) {
                if ($attribute->isInteger()) {
                    /** @var Operator $value */
                    $values = $value->getValues();
                    foreach ($values as $index => $operand) {
                        if (! \is_string($operand) || ! BigInt::isIntegerString($operand)) {
                            continue;
                        }
                        if (! BigInt::fitsPhpInt($operand)) {
                            throw new TypeException('MongoDB cannot safely apply an integer operator outside the signed 64-bit range.');
                        }
                        $values[$index] = (int) $operand;
                    }
                    $value->setValues($values);
                }
                continue;
            }

            if ($array) {
                if (is_string($value)) {
                    $decoded = json_decode($value, true);
                    if (json_last_error() !== JSON_ERROR_NONE) {
                        throw new DatabaseException('Failed to decode JSON for attribute '.$key.': '.json_last_error_msg());
                    }
                    $value = $decoded;
                }
                if (!\is_array($value)) {
                    $value = [$value];
                }
            } else {
                $value = [$value];
            }

            /** @var array<mixed> $value */
            foreach ($value as $index => $node) {
                switch ($type) {
                    case ColumnType::Datetime:
                        if (! ($node instanceof UTCDateTime)) {
                            /** @var mixed $node */
                            $nodeStr = \is_string($node) ? $node : (\is_scalar($node) ? (string) $node : '');
                            if (\is_numeric($nodeStr)) {
                                $node = new UTCDateTime((int) $nodeStr);
                            } else {
                                $node = new UTCDateTime(new NativeDateTime($nodeStr));
                            }
                        }
                        break;
                    case ColumnType::Object:
                        /** @var mixed $node */
                        $nodeStr = \is_string($node) ? $node : (\is_scalar($node) ? (string) $node : '');
                        $node = json_decode($nodeStr);
                        break;
                    default:
                        break;
                }
                $value[$index] = $node;
            }
            $document->setAttribute($key, ($array) ? $value : $value[0]);
        }

        if (! $this->supports(Capability::DefinedAttributes)) {
            foreach ($document->getArrayCopy() as $key => $value) {
                $key = (string) $key;
                if (in_array($this->getInternalKeyForAttribute($key), Database::INTERNAL_ATTRIBUTE_KEYS)) {
                    continue;
                }
                if (is_string($value) && $this->isExtendedIsoDatetime($value)) {
                    try {
                        $newValue = new UTCDateTime(new NativeDateTime($value));
                        $document->setAttribute($key, $newValue);
                    } catch (Throwable $th) {
                        // skip -> a valid string
                    }
                }
            }
        }

        return $document;
    }

    #[\Override]
    public function castAfter(Document $collection, array $documents): array
    {
        $casts = $this->getReadCasts($collection);
        $defined = $this->supports(Capability::DefinedAttributes);

        foreach ($documents as $index => $document) {
            $documents[$index] = $this->castRead($casts, $defined, $document);
        }

        return $documents;
    }

    /**
     * The key, type and array flag of every collection attribute, then of every internal attribute.
     *
     * @return list<array{0: string, 1: ColumnType, 2: bool}>
     */
    private function getReadCasts(Document $collection): array
    {
        $casts = [];
        foreach (self::collectionAttributesWithInternal($collection) as $attribute) {
            $casts[] = [$attribute->key, $attribute->type, $attribute->array];
        }

        return $casts;
    }

    /**
     * @param  list<array{0: string, 1: ColumnType, 2: bool}>  $casts
     */
    private function castRead(array $casts, bool $defined, Document $document): Document
    {
        if ($document->isEmpty()) {
            return $document;
        }

        foreach ($casts as [$key, $type, $array]) {
            $stored = $document->getAttribute($key);
            if (is_null($stored)) {
                continue;
            }

            if (Operator::isOperator($stored)) {
                continue;
            }

            $value = $stored;
            if ($array) {
                if (is_string($value)) {
                    $decoded = json_decode($value, true);
                    if (json_last_error() !== JSON_ERROR_NONE) {
                        throw new DatabaseException('Failed to decode JSON for attribute '.$key.': '.json_last_error_msg());
                    }
                    $value = $decoded;
                }
                if (!\is_array($value)) {
                    $value = [$value];
                }
            } else {
                $value = [$value];
            }

            /** @var array<mixed> $value */
            foreach ($value as $index => $node) {
                $cast = match ($type) {
                    ColumnType::BigInteger, ColumnType::Integer => \is_int($node)
                        ? $node
                        : ($node instanceof Int64
                            ? (int) (string) $node
                            : (\is_numeric($node) ? (int) $node : 0)),
                    ColumnType::String, ColumnType::Id => \is_string($node) ? $node : (\is_scalar($node) ? (string) $node : $node),
                    ColumnType::Float, ColumnType::Double => \is_float($node) ? $node : (\is_numeric($node) ? (float) $node : 0.0),
                    ColumnType::Boolean => \is_scalar($node) ? (bool) $node : $node,
                    ColumnType::Datetime => $this->convertUtcDateToString($node),
                    ColumnType::Object => is_object($node) && get_class($node) === stdClass::class
                        ? $this->convertStdClassToArray($node)
                        : $node,
                    default => $node,
                };
                if ($cast !== $node) {
                    $value[$index] = $cast;
                }
            }

            $value = $array ? $value : $value[0];
            if ($value !== $stored || $key === Document::PERMISSIONS) {
                $document->setAttribute($key, $value);
            }
        }

        if (! $defined) {
            foreach ($document->getArrayCopy() as $key => $value) {
                // mongodb results out a stdclass for objects
                if (is_object($value) && get_class($value) === stdClass::class) {
                    $document->setAttribute($key, $this->convertStdClassToArray($value));
                } elseif ($value instanceof UTCDateTime) {
                    $document->setAttribute($key, $this->convertUtcDateToString($value));
                }
            }
        }

        return $document;
    }

    #[\Override]
    public function castDatetime(string $value): mixed
    {
        return new UTCDateTime(new NativeDateTime($value));
    }

    /**
     * MongoDB field names cannot start with $ or contain dots.
     */
    protected function escapeMongoFieldName(string $name): string
    {
        if (\str_starts_with($name, '$')) {
            $name = '_'.\substr($name, 1);
        }
        if (\str_contains($name, '.')) {
            $name = \str_replace('.', '__dot__', $name);
        }

        return $name;
    }

    /**
     * Escape query attribute names that contain dots and match known collection attributes.
     * This distinguishes field names with dots (like 'collectionSecurity.Parent') from
     * nested object paths (like 'profile.level1.value').
     *
     * @param  array<Query>  $queries
     */
    protected function escapeQueryAttributes(Document $collection, array $queries): void
    {
        $dotAttributes = $this->getEscapedAttributes($collection);

        if (empty($dotAttributes)) {
            return;
        }

        $this->escapeQueryFields($queries, $dotAttributes);
    }

    /**
     * @param  array<mixed>  $queries
     * @param  array<string, string>  $dotAttributes
     */
    private function escapeQueryFields(array $queries, array $dotAttributes): void
    {
        foreach ($queries as $query) {
            if (! $query instanceof Query) {
                continue;
            }

            $method = $query->getMethod();
            if ($method === Method::And || $method === Method::Or) {
                $this->escapeQueryFields($query->getValues(), $dotAttributes);

                continue;
            }

            if ($method === Method::Exists || $method === Method::NotExists) {
                $query->setValues(\array_map(
                    static fn (mixed $field): mixed => \is_string($field) ? $dotAttributes[$field] ?? $field : $field,
                    $query->getValues(),
                ));

                continue;
            }

            $attribute = $query->getAttribute();
            if (isset($dotAttributes[$attribute])) {
                $query->setAttribute($dotAttributes[$attribute]);
            }
        }
    }

    /**
     * The stored field name of each collection attribute whose key holds a dot or starts with `$`.
     *
     * @return array<string, string>
     */
    private function getEscapedAttributes(Document $collection): array
    {
        $dotAttributes = [];
        foreach (self::collectionAttributes($collection) as $attribute) {
            $key = $attribute->key;
            if (\str_contains($key, '.') || \str_starts_with($key, '$')) {
                $dotAttributes[$key] = $this->escapeMongoFieldName($key);
            }
        }

        return $dotAttributes;
    }

    /**
     * Ensure relationship attributes have default null values in MongoDB documents.
     * MongoDB doesn't store null fields, so we need to add them for schema compatibility.
     */
    protected function ensureRelationshipDefaults(Document $collection, Document $document): void
    {
        foreach (self::collectionAttributes($collection) as $attribute) {
            $relationship = $attribute->relationship;
            if ($relationship === null || $document->offsetExists($attribute->key)) {
                continue;
            }

            $parent = $attribute->side === RelationshipSide::Parent;
            $storesData = match ($relationship->type) {
                RelationshipType::OneToOne => $parent || $relationship->twoWay,
                RelationshipType::OneToMany => ! $parent,
                RelationshipType::ManyToOne => $parent,
                RelationshipType::ManyToMany => false,
            };

            if ($storesData) {
                $document->setAttribute($attribute->key, null);
            }
        }
    }

    /**
     * Keys cannot begin with $ in MongoDB
     * Convert $ prefix to _ on $id, $permissions, and $collection
     *
     * @param  array<mixed>  $array  A document's fields, or a nested value of one (a list keeps its keys)
     * @return array<string, mixed>
     */
    protected function replaceCharacters(string $from, string $to, array $array): array
    {
        $keysToRename = [];
        foreach ($array as $k => $v) {
            if (is_array($v)) {
                $array[$k] = $this->replaceCharacters($from, $to, $v);
            }

            if (\is_int($k)) {
                continue;
            }

            $newKey = $k;

            $clean_key = str_replace($from, '', $k);
            if (in_array($clean_key, self::PREFIX_SWAPPED_KEYS)) {
                $newKey = str_replace($from, $to, $k);
            } elseif (\str_starts_with($k, $from) && ! in_array($k, [Document::ID, Document::SEQUENCE, Document::TENANT, Storage::UID, Storage::SEQUENCE, Storage::TENANT])) {
                // Handle any other key starting with the 'from' char (e.g. user-defined $-prefixed keys)
                $newKey = $to.\substr($k, \strlen($from));
            }

            if ($from === '$' && \str_contains($newKey, '.')) {
                $newKey = \str_replace('.', '__dot__', $newKey);
            } elseif ($from === '_' && \str_contains($k, '__dot__')) {
                $newKey = \str_replace('__dot__', '.', $newKey);
            }

            if ($newKey !== $k) {
                $keysToRename[$k] = $newKey;
            }
        }

        foreach ($keysToRename as $oldKey => $newKey) {
            $array[$newKey] = $array[$oldKey];
            unset($array[$oldKey]);
        }

        if ($from === '_') {
            if (isset($array[Storage::SEQUENCE])) {
                $array[Document::SEQUENCE] = $this->stringifyIdentifier($array[Storage::SEQUENCE]);
                unset($array[Storage::SEQUENCE]);
            }
            if (isset($array[Storage::UID])) {
                $array[Document::ID] = $this->stringifyIdentifier($array[Storage::UID]);
                unset($array[Storage::UID]);
            }
            if (\array_key_exists(Storage::TENANT, $array)) {
                $tenant = $array[Storage::TENANT];
                $array[Document::TENANT] = \is_int($tenant) || $tenant === null ? $tenant : $this->stringifyIdentifier($tenant);
                unset($array[Storage::TENANT]);
            }
        } elseif ($from === '$') {
            if (isset($array[Document::ID])) {
                $array[Storage::UID] = $array[Document::ID];
                unset($array[Document::ID]);
            }
            if (isset($array[Document::SEQUENCE])) {
                $array[Storage::SEQUENCE] = $array[Document::SEQUENCE];
                unset($array[Document::SEQUENCE]);
            }
            if (\array_key_exists(Document::TENANT, $array)) {
                $array[Storage::TENANT] = $array[Document::TENANT];
                unset($array[Document::TENANT]);
            }
        }

        /** @var array<string, mixed> $array */
        return $array;
    }

    private function stringifyIdentifier(mixed $value): string
    {
        if (\is_string($value)) {
            return $value;
        }

        if (\is_scalar($value)) {
            return (string) $value;
        }

        if (\is_object($value) && \method_exists($value, '__toString')) {
            return (string) $value;
        }

        return '';
    }

    /**
     * @param  array<Query>  $queries
     * @return array<mixed>
     *
     * @throws Exception
     */
    protected function buildFilters(array $queries, string $separator = '$and'): array
    {
        $filters = [];
        $queries = Query::groupByType($queries)->filters;

        foreach ($queries as $query) {
            if ($query->isNested()) {
                if ($query->getMethod() === Method::ElemMatch) {
                    /** @var array<Query> $elemMatchValues */
                    $elemMatchValues = $query->getValues();
                    $filters[$separator][] = [
                        $query->getAttribute() => [
                            '$elemMatch' => $this->buildFilters($elemMatchValues, $separator),
                        ],
                    ];

                    continue;
                }

                $operator = $this->getQueryOperator($query->getMethod());

                /** @var array<Query> $nestedValues */
                $nestedValues = $query->getValues();
                $filters[$separator][] = $this->buildFilters($nestedValues, $operator);
            } else {
                $filters[$separator][] = $this->buildFilter($query);
            }
        }

        return $filters;
    }

    /**
     * @return array<mixed>
     *
     * @throws Exception
     */
    protected function buildFilter(Query $query): array
    {
        // Normalize extended ISO 8601 datetime strings in query values to UTCDateTime
        // so they can be correctly compared against datetime fields stored in MongoDB.
        if (! $this->supports(Capability::DefinedAttributes) || \in_array($query->getAttribute(), [Document::CREATED_AT, Document::UPDATED_AT], true)) {
            $values = $query->getValues();
            foreach ($values as $k => $value) {
                if (is_string($value) && $this->isExtendedIsoDatetime($value)) {
                    try {
                        $values[$k] = $this->toMongoDatetime($value);
                    } catch (Throwable $th) {
                        // Leave value as-is if it cannot be parsed as a datetime
                    }
                }
            }
            $query->setValues($values);
        }

        if ($query->getAttribute() === Document::ID) {
            $query->setAttribute(Storage::UID);
        } elseif ($query->getAttribute() === Document::SEQUENCE) {
            $query->setAttribute(Storage::SEQUENCE);
            $values = $query->getValues();
            foreach ($values as $k => $v) {
                $values[$k] = $v;
            }
            $query->setValues($values);
        } elseif ($query->getAttribute() === Document::CREATED_AT) {
            $query->setAttribute(Storage::CREATED_AT);
        } elseif ($query->getAttribute() === Document::UPDATED_AT) {
            $query->setAttribute(Storage::UPDATED_AT);
        } elseif (\str_starts_with($query->getAttribute(), '$')) {
            $query->setAttribute($this->escapeMongoFieldName($query->getAttribute()));
        }

        $attribute = $query->getAttribute();
        $operator = $this->getQueryOperator($query->getMethod());

        $value = match ($query->getMethod()) {
            Method::IsNull,
            Method::IsNotNull => null,
            Method::Exists => true,
            Method::NotExists => false,
            default => $this->getQueryValue(
                $query->getMethod(),
                count($query->getValues()) > 1
                    ? $query->getValues()
                    : $query->getValues()[0]
            ),
        };

        /** @var array<string, mixed> $filter */
        $filter = [];
        if ($query->isObjectAttribute() && ! \str_contains($attribute, '.') && in_array($query->getMethod(), [Method::Equal, Method::Contains, Method::ContainsAny, Method::ContainsAll, Method::NotContains, Method::NotEqual])) {
            $this->handleObjectFilters($query, $filter);

            return $filter;
        }

        if ($operator == '$eq' && \is_array($value)) {
            /** @var array<string, mixed> $attrFilter1 */
            $attrFilter1 = [];
            $attrFilter1['$in'] = $value;
            $filter[$attribute] = $attrFilter1;
        } elseif ($operator == '$ne' && \is_array($value)) {
            /** @var array<string, mixed> $attrFilter2 */
            $attrFilter2 = [];
            $attrFilter2['$nin'] = $value;
            $filter[$attribute] = $attrFilter2;
        } elseif ($operator == '$all') {
            /** @var array<string, mixed> $attrFilter3 */
            $attrFilter3 = [];
            $attrFilter3['$all'] = $query->getValues();
            $filter[$attribute] = $attrFilter3;
        } elseif ($operator == '$in') {
            if (in_array($query->getMethod(), [Method::Contains, Method::ContainsAny]) && ! $query->onArray()) {
                if (is_array($value)) {
                    $filter['$or'] = array_map(fn ($item) => [
                        $attribute => [
                            '$regex' => $this->createSafeRegex(
                                \is_string($item) ? $item : (\is_scalar($item) ? (string) $item : ''),
                                '.*%s.*',
                                'i'
                            ),
                        ],
                    ], $value);
                } else {
                    $valueStr = \is_string($value) ? $value : (\is_scalar($value) ? (string) $value : '');
                    /** @var array<string, mixed> $attrFilter4 */
                    $attrFilter4 = [];
                    $attrFilter4['$regex'] = $this->createSafeRegex($valueStr, '.*%s.*');
                    $filter[$attribute] = $attrFilter4;
                }
            } else {
                /** @var array<string, mixed> $attrFilter5 */
                $attrFilter5 = [];
                $attrFilter5['$in'] = $query->getValues();
                $filter[$attribute] = $attrFilter5;
            }
        } elseif ($operator === 'notContains') {
            if (! $query->onArray()) {
                $valueStr = \is_string($value) ? $value : (\is_scalar($value) ? (string) $value : '');
                $filter[$attribute] = ['$not' => $this->createSafeRegex($valueStr, '.*%s.*')];
            } else {
                /** @var array<string, mixed> $attrFilter6 */
                $attrFilter6 = [];
                $attrFilter6['$nin'] = $query->getValues();
                $attrFilter6['$ne'] = null;
                $filter[$attribute] = $attrFilter6;
            }
        } elseif ($operator == '$search') {
            if ($query->getMethod() === Method::NotSearch) {
                // MongoDB doesn't support negating $text expressions directly
                // Use regex as fallback for NOT search while keeping fulltext for positive search
                if (empty($value)) {
                    // If value is not passed, don't add any filter - this will match all documents
                } else {
                    $valueStr = \is_string($value) ? $value : (\is_scalar($value) ? (string) $value : '');
                    $filter[$attribute] = ['$not' => $this->createSafeRegex($valueStr, '.*%s.*')];
                }
            } else {
                /** @var array<string, mixed> $textFilter */
                $textFilter = \is_array($filter['$text'] ?? null) ? $filter['$text'] : [];
                $textFilter[$operator] = $value;
                $filter['$text'] = $textFilter;
            }
        } elseif ($query->getMethod() === Method::Between) {
            /** @var array<mixed> $valueArray */
            $valueArray = \is_array($value) ? $value : [];
            /** @var array<string, mixed> $attrFilter7 */
            $attrFilter7 = [];
            $attrFilter7['$lte'] = $valueArray[1] ?? null;
            $attrFilter7['$gte'] = $valueArray[0] ?? null;
            $filter[$attribute] = $attrFilter7;
        } elseif ($query->getMethod() === Method::NotBetween) {
            /** @var array<mixed> $valueArray2 */
            $valueArray2 = \is_array($value) ? $value : [];
            $filter['$or'] = [
                [$attribute => ['$lt' => $valueArray2[0] ?? null]],
                [$attribute => ['$gt' => $valueArray2[1] ?? null]],
            ];
        } elseif ($operator === '$regex' && $query->getMethod() === Method::NotStartsWith) {
            $valueStr = \is_string($value) ? $value : (\is_scalar($value) ? (string) $value : '');
            $filter[$attribute] = ['$not' => $this->createSafeRegex($valueStr, '^%s')];
        } elseif ($operator === '$regex' && $query->getMethod() === Method::NotEndsWith) {
            $valueStr = \is_string($value) ? $value : (\is_scalar($value) ? (string) $value : '');
            $filter[$attribute] = ['$not' => $this->createSafeRegex($valueStr, '%s$')];
        } elseif ($operator === '$exists') {
            /** @var array<mixed> $existsOr */
            $existsOr = \is_array($filter['$or'] ?? null) ? $filter['$or'] : [];
            foreach ($query->getValues() as $existsAttribute) {
                $existsAttrStr = \is_string($existsAttribute) ? $existsAttribute : (\is_scalar($existsAttribute) ? (string) $existsAttribute : '');
                $existsOr[] = [$existsAttrStr => [$operator => $value]];
            }
            $filter['$or'] = $existsOr;
        } else {
            /** @var array<string, mixed> $attrFilterDefault */
            $attrFilterDefault = \is_array($filter[$attribute] ?? null) ? $filter[$attribute] : [];
            $attrFilterDefault[$operator] = $value;
            $filter[$attribute] = $attrFilterDefault;
        }

        return $filter;
    }

    /**
     * @throws Exception
     */
    protected function getQueryOperator(Method $operator): string
    {
        return match ($operator) {
            Method::Equal,
            Method::IsNull => '$eq',
            Method::NotEqual,
            Method::IsNotNull => '$ne',
            Method::LessThan => '$lt',
            Method::LessThanEqual => '$lte',
            Method::GreaterThan => '$gt',
            Method::GreaterThanEqual => '$gte',
            Method::Contains => '$in',
            Method::ContainsAny => '$in',
            Method::ContainsAll => '$all',
            Method::NotContains => 'notContains',
            Method::Search => '$search',
            Method::NotSearch => '$search',
            Method::Between => 'between',
            Method::NotBetween => 'notBetween',
            Method::StartsWith,
            Method::NotStartsWith,
            Method::EndsWith,
            Method::NotEndsWith,
            Method::Regex => '$regex',
            Method::Or => '$or',
            Method::And => '$and',
            Method::Exists,
            Method::NotExists => '$exists',
            Method::ElemMatch => '$elemMatch',
            default => throw new DatabaseException('Unknown operator: '.$operator->value),
        };
    }

    protected function getQueryValue(Method $method, mixed $value): mixed
    {
        return match ($method) {
            Method::StartsWith => '^'.preg_quote(\is_string($value) ? $value : (\is_scalar($value) ? (string) $value : ''), '/'),
            Method::EndsWith => preg_quote(\is_string($value) ? $value : (\is_scalar($value) ? (string) $value : ''), '/').'$',
            default => $value,
        };
    }

    /**
     * @throws Exception
     */
    protected function getOrder(OrderDirection $order): int
    {
        return match ($order) {
            OrderDirection::Asc => 1,
            OrderDirection::Desc => -1,
            OrderDirection::Random => throw new QueryException('Random order is not supported by this adapter'),
        };
    }

    private static function indexedColumnType(string $type): ?ColumnType
    {
        try {
            return Attribute::typeFromStored($type);
        } catch (StructureException) {
            return null;
        }
    }

    /**
     * @param  Document|string  $indexOrType  Index document or index type string
     */
    protected function shouldAddTenantToIndex(Index|Document|string|IndexType $indexOrType): bool
    {
        if (! $this->sharedTables) {
            return false;
        }

        if ($indexOrType instanceof Index) {
            $indexType = $indexOrType->type;
        } elseif ($indexOrType instanceof Document) {
            $rawIndexType = $indexOrType->getAttribute('type');
            $indexTypeValue = \is_string($rawIndexType) ? $rawIndexType : (\is_scalar($rawIndexType) ? (string) $rawIndexType : '');
            $indexType = IndexType::tryFrom($indexTypeValue) ?? IndexType::Key;
        } elseif ($indexOrType instanceof IndexType) {
            $indexType = $indexOrType;
        } else {
            $indexType = IndexType::tryFrom($indexOrType) ?? IndexType::Key;
        }

        return $indexType !== IndexType::Ttl;
    }

    /**
     * @param  array<string>  $selections
     * @return array<string, int>
     */
    private function getAttributeProjection(Document $collection, array $selections): array
    {
        $projection = [];
        $escaped = $this->getEscapedAttributes($collection);

        $internalKeys = \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            Database::internalAttributesFor(true),
        );

        foreach ($selections as $selection) {
            // Skip internal attributes since all are selected by default
            if (\in_array($selection, $internalKeys)) {
                continue;
            }

            $projection[$escaped[$selection] ?? $selection] = 1;
        }

        $projection[Storage::UID] = 1;
        $projection[Storage::SEQUENCE] = 1;
        $projection[Storage::CREATED_AT] = 1;
        $projection[Storage::UPDATED_AT] = 1;
        $projection[Storage::PERMISSIONS] = 1;

        return $projection;
    }

    /**
     * @return array<mixed>
     */
    protected function flattenArray(mixed $list): array
    {
        if (! is_array($list)) {
            return [$list];
        }

        $newArray = [];

        foreach ($list as $value) {
            $newArray = array_merge($newArray, $this->flattenArray($value));
        }

        return $newArray;
    }

    /**
     * @param  array<string, mixed>|Document  $target
     * @return array<string, mixed>
     */
    protected function removeNullKeys(array|Document $target): array
    {
        $target = \is_array($target) ? $target : $target->getArrayCopy();
        $cleaned = [];

        foreach ($target as $key => $value) {
            if (\is_null($value)) {
                continue;
            }

            $cleaned[$key] = $value;
        }

        return $cleaned;
    }

    protected function processException(Throwable $e): Throwable
    {
        if ($e->getCode() === self::MAXIMUM_TIME_EXPIRED || $e->getCode() === self::EXCEEDED_TIME_LIMIT) {
            return new TimeoutException('Query timed out', $e->getCode(), $e);
        }

        if ($e->getCode() === self::DUPLICATE_KEY || $e->getCode() === self::DUPLICATE_KEY_ON_UPDATE) {
            $index = $this->getViolatedIndex($e->getMessage());
            if ($index !== null && $index !== Storage::UID && $index !== '_id_') {
                return new UniqueException(UniqueException::MESSAGE, $e->getCode(), $e);
            }
            if ($index === Storage::UID) {
                return new IdentifierException('Document already exists', $e->getCode(), $e);
            }

            return new DuplicateException('Document already exists', $e->getCode(), $e);
        }

        if ($e->getCode() === self::NAMESPACE_EXISTS) {
            return new DuplicateException('Collection already exists', $e->getCode(), $e);
        }

        if ($e->getCode() === self::INDEX_OPTIONS_CONFLICT) {
            return new DuplicateException('Index already exists', $e->getCode(), $e);
        }

        if ($e->getCode() === self::NO_SUCH_TRANSACTION) {
            return new TransactionException('No active transaction', $e->getCode(), $e);
        }

        if ($e->getCode() === self::WRITE_CONFLICT) {
            return new TransactionException('Transaction aborted', $e->getCode(), $e);
        }

        if ($e->getCode() === self::TYPE_MISMATCH) {
            return new TypeException('Invalid operation', $e->getCode(), $e);
        }

        if ($e->getCode() === self::INVALID_REGULAR_EXPRESSION) {
            return new QueryException('Invalid regular expression', $e->getCode(), $e);
        }

        if ($e->getCode() === self::VALUE_OUT_OF_RANGE) {
            return new LimitException('Value out of range', $e->getCode(), $e);
        }

        return $e;
    }

    /**
     * The index a duplicate key error names, at the first `index:` of the message. The collation of an index that has
     * one stands between its name and the value, which may hold the same words.
     */
    protected function getViolatedIndex(string $message): ?string
    {
        if (\preg_match('/^(?:(?!index:).)*index:\s*(\S+)\s+(?:collation:|dup key)/s', $message, $matches) !== 1) {
            return null;
        }

        return $matches[1];
    }

    protected function isExtendedIsoDatetime(string $value): bool
    {
        /**
         * Min:
         *   YYYY-MM-DDTHH:mm:ssZ             (20)
         *   YYYY-MM-DDTHH:mm:ss+HH:MM        (25)
         *
         * Max:
         *   YYYY-MM-DDTHH:mm:ss.fffffZ       (26)
         *   YYYY-MM-DDTHH:mm:ss.fffff+HH:MM  (31)
         */
        $length = strlen($value);

        // absolute minimum
        if ($length < 20) {
            return false;
        }

        // fixed datetime fingerprints
        if (
            ! isset($value[19]) ||
            $value[4] !== '-' ||
            $value[7] !== '-' ||
            $value[10] !== 'T' ||
            $value[13] !== ':' ||
            $value[16] !== ':'
        ) {
            return false;
        }

        $hasZ = ($value[$length - 1] === 'Z');

        $hasOffset = (
            $length >= 25 &&
            ($value[$length - 6] === '+' || $value[$length - 6] === '-') &&
            $value[$length - 3] === ':'
        );

        if (! $hasZ && ! $hasOffset) {
            return false;
        }

        if ($hasOffset && $length > 31) {
            return false;
        }

        if ($hasZ && $length > 26) {
            return false;
        }

        $digitPositions = [
            0, 1, 2, 3,
            5, 6,
            8, 9,
            11, 12,
            14, 15,
            17, 18,
        ];

        $timeEnd = $hasZ ? $length - 1 : $length - 6;

        // fractional seconds
        if ($timeEnd > 19) {
            if ($value[19] !== '.' || $timeEnd < 21) {
                return false;
            }
            for ($i = 20; $i < $timeEnd; $i++) {
                $digitPositions[] = $i;
            }
        }

        // timezone offset numeric digits
        if ($hasOffset) {
            foreach ([$length - 5, $length - 4, $length - 2, $length - 1] as $i) {
                $digitPositions[] = $i;
            }
        }

        foreach ($digitPositions as $i) {
            if (! ctype_digit($value[$i])) {
                return false;
            }
        }

        return true;
    }

    protected function convertUtcDateToString(mixed $node): mixed
    {
        if ($node instanceof UTCDateTime) {
            $node = DateTime::format($node->toDateTime());
        } elseif (is_array($node) && isset($node['$date'])) {
            // Extended JSON an (array) cast leaves: {"$date":{"$numberLong":"1760405478290"}}
            if (is_array($node['$date']) && isset($node['$date']['$numberLong'])) {
                /** @var mixed $numberLongVal */
                $numberLongVal = $node['$date']['$numberLong'];
                $milliseconds = \is_int($numberLongVal) ? $numberLongVal : (\is_numeric($numberLongVal) ? (int) $numberLongVal : 0);
                $seconds = intdiv($milliseconds, 1000);
                $microseconds = ($milliseconds % 1000) * 1000;
                $dateTime = NativeDateTime::createFromFormat('U.u', $seconds.'.'.str_pad((string) $microseconds, 6, '0'));
                if ($dateTime) {
                    $dateTime->setTimezone(new DateTimeZone('UTC'));
                    $node = DateTime::format($dateTime);
                }
            }
        } elseif (is_string($node)) {
            // Already a string, validate and pass through
            try {
                new NativeDateTime($node);
            } catch (Exception $e) {
                // Invalid date string, skip
            }
        }

        return $node;
    }

    /**
     * @param  array<string, mixed>  $options
     * @return array<string, mixed>
     */
    private function getTransactionOptions(array $options = []): array
    {
        if ($this->inTransaction > 0 && $this->session !== null) {
            // Pass the session array directly - the client will handle the transaction state internally
            $options['session'] = $this->session;
        }

        return $options;
    }

    /**
     * @param  string  $pattern  The pattern template (e.g., ".*%s.*" for contains)
     */
    private function createSafeRegex(string $value, string $pattern = '%s', string $flags = 'i'): Regex
    {
        $escaped = preg_quote($value, '/');

        $finalPattern = sprintf($pattern, $escaped);

        return new Regex($finalPattern, $flags);
    }

    /**
     * @param  array<string, mixed>  $document
     * @param  array<string, mixed>  $options
     * @return array<string, mixed>
     *
     * @throws DuplicateException
     * @throws Exception
     */
    private function insertDocument(string $name, array $document, array $options = []): array
    {
        try {
            $this->client->insert($name, $document, $options);
            $filters = [Storage::UID => $document[Storage::UID]];
            if ($this->sharedTables) {
                $filters[Storage::TENANT] = $document[Storage::TENANT] ?? null;
            }

            try {
                $findResult = $this->client->find(
                    $name,
                    $filters,
                    array_merge(['limit' => 1], $options)
                );
                /** @var \stdClass $findResultCursor */
                $findResultCursor = $findResult->cursor;
                /** @var array<mixed> $firstBatch */
                $firstBatch = $findResultCursor->firstBatch;
                $result = $firstBatch[0];
            } catch (MongoException $e) {
                throw $this->processException($e);
            }

            /** @var array<string, mixed> $toArrayResult */
            $toArrayResult = $this->client->toArray($result) ?? [];
            return $toArrayResult;
        } catch (MongoException $e) {
            throw $this->processException($e);
        }
    }

    /**
     * MongoDB uses a partial index for a query only when the query implies its filter, and a filter on a value implies
     * `$exists` but never `$type`. A unique index requires every field to exist with its stored type, so null values
     * never collide. A key index requires only its leading field to exist, so a filter on that field, alone or with
     * the following ones, can use it.
     *
     * @param  non-empty-array<string, ColumnType|null>  $fields  stored field name => attribute type (null when
     *                                                         unknown), in index order
     * @return array<string, array<string, mixed>>
     */
    private function getPartialFilterExpression(IndexType $type, array $fields): array
    {
        if ($type !== IndexType::Unique) {
            return [\array_key_first($fields) => ['$exists' => true]];
        }

        $filter = [];
        foreach ($fields as $field => $attributeType) {
            $filter[$field] = ['$exists' => true, '$type' => $this->getMongoTypeCode($attributeType)];
        }

        return $filter;
    }

    /**
     * The BSON types a stored value of the column type can have. PHP integers are written as int
     * or long by magnitude, and a float attribute also accepts integers. A value of unknown type
     * (a schemaless or internal attribute) may have any type the driver writes but null.
     *
     * @return string|list<string>
     */
    private function getMongoTypeCode(?ColumnType $type): string|array
    {
        return match ($type) {
            null => self::NON_NULL_BSON_TYPES,
            ColumnType::String,
            ColumnType::Varchar,
            ColumnType::Text,
            ColumnType::MediumText,
            ColumnType::LongText,
            ColumnType::Id,
            ColumnType::Uuid7 => 'string',
            ColumnType::BigInteger,
            ColumnType::Integer => ['int', 'long'],
            ColumnType::Float,
            ColumnType::Double => ['double', 'int', 'long'],
            ColumnType::Boolean => 'bool',
            ColumnType::Datetime => 'date',
            default => 'string'
        };
    }

    /**
     * @throws Exception
     */
    private function toMongoDatetime(string $dt): UTCDateTime
    {
        return new UTCDateTime(new NativeDateTime($dt));
    }

    /**
     * Recursive function to replace chars in array keys, while
     * skipping any that are explicitly excluded.
     *
     * @param  array<string, mixed>  $array
     * @param  array<string>  $exclude
     * @return array<string, mixed>
     */
    private function replaceInternalIdsKeys(array $array, string $from, string $to, array $exclude = []): array
    {
        $result = [];

        foreach ($array as $key => $value) {
            if (! in_array($key, $exclude)) {
                $key = str_replace($from, $to, $key);
            }

            if (is_array($value)) {
                /** @var array<string, mixed> $value */
                $result[$key] = $this->replaceInternalIdsKeys($value, $from, $to, $exclude);
            } else {
                $result[$key] = $value;
            }
        }

        return $result;
    }

    /**
     * @param  array<string, mixed>  $filter
     */
    private function handleObjectFilters(Query $query, array &$filter): void
    {
        $conditions = [];
        $isNot = in_array($query->getMethod(), [Method::NotContains, Method::NotEqual]);
        $values = $query->getValues();
        foreach ($values as $attribute => $value) {
            $flattened = $this->flattenWithDotNotation(is_string($attribute) ? $attribute : '', $value);
            $leaves = [];
            foreach ($flattened as $field => $queryValue) {
                $key = $field === '' ? $query->getAttribute() : $query->getAttribute().'.'.$field;
                switch ($query->getMethod()) {
                    case Method::Contains:
                    case Method::ContainsAny:
                    case Method::ContainsAll:
                    case Method::NotContains:
                        $arrayValue = \is_array($queryValue) ? $queryValue : [$queryValue];
                        $leaves[] = [$key => [$isNot ? '$nin' : '$in' => $arrayValue]];
                        break;

                    case Method::Equal:
                    case Method::NotEqual:
                        if (\is_array($queryValue)) {
                            $leaves[] = [$key => [$isNot ? '$nin' : '$in' => $queryValue]];
                        } else {
                            $leaves[] = [$key => [$isNot ? '$ne' : '$eq' => $queryValue]];
                        }
                        break;
                }
            }

            if (count($leaves) === 1) {
                $conditions[] = $leaves[0];
            } elseif (count($leaves) > 1) {
                // An object matches when every field matches, so a negated one needs only one field to differ
                $conditions[] = [$isNot ? '$or' : '$and' => $leaves];
            }
        }

        $logicalOperator = $isNot ? '$and' : '$or';
        if (count($conditions) && isset($filter[$logicalOperator])) {
            $existingLogical = $filter[$logicalOperator];
            /** @var array<mixed> $existingLogicalArr */
            $existingLogicalArr = \is_array($existingLogical) ? $existingLogical : [];
            $filter[$logicalOperator] = array_merge($existingLogicalArr, $conditions);
        } else {
            $filter[$logicalOperator] = $conditions;
        }
    }

    /**
     * Flatten a nested associative array into Mongo-style dot notation.
     *
     * @return array<string, mixed>
     */
    private function flattenWithDotNotation(string $key, mixed $value, string $prefix = ''): array
    {
        /** @var array<string, mixed> $result */
        $result = [];

        /** @var array<array{0: string, 1: mixed}> $stack */
        $stack = [];

        $initialKey = $prefix === '' ? $key : $prefix.'.'.$key;
        $stack[] = [$initialKey, $value];
        while (! empty($stack)) {
            $item = array_pop($stack);
            /** @var array{0: string, 1: mixed} $item */
            [$currentPath, $currentValue] = $item;
            if (is_array($currentValue) && ! array_is_list($currentValue)) {
                foreach ($currentValue as $nextKey => $nextValue) {
                    $nextKeyStr = (string) $nextKey;
                    $nextPath = $currentPath === '' ? $nextKeyStr : $currentPath.'.'.$nextKeyStr;
                    $stack[] = [$nextPath, $nextValue];
                }
            } else {
                // leaf node
                $result[$currentPath] = $currentValue;
            }
        }

        return $result;
    }

    private function convertStdClassToArray(mixed $value): mixed
    {
        if (is_object($value) && get_class($value) === stdClass::class) {
            $properties = get_object_vars($value);

            return $properties === [] ? $value : $this->convertStdClassValues($properties);
        }

        if (is_array($value)) {
            return $this->convertStdClassValues($value);
        }

        return $value;
    }

    /**
     * @param  array<mixed>  $values
     * @return array<mixed>
     */
    private function convertStdClassValues(array $values): array
    {
        foreach ($values as $key => $value) {
            if (\is_array($value) || \is_object($value)) {
                $values[$key] = $this->convertStdClassToArray($value);
            }
        }

        return $values;
    }

    /**
     * Get fields to unset for schemaless upsert operations
     *
     * @param  array<string, mixed>  $record
     * @return array<string, string>
     */
    private function getUpsertAttributeRemovals(Document $oldDocument, Document $newDocument, array $record): array
    {
        $unsetFields = [];

        if ($this->supports(Capability::DefinedAttributes) || $oldDocument->isEmpty()) {
            return $unsetFields;
        }

        $oldUserAttributes = $oldDocument->getAttributes();
        $newUserAttributes = $newDocument->getAttributes();

        $protectedFields = [Storage::UID, Storage::SEQUENCE, Storage::CREATED_AT, Storage::UPDATED_AT, Storage::PERMISSIONS, Storage::TENANT];

        foreach ($oldUserAttributes as $originalKey => $originalValue) {
            if (in_array($originalKey, $protectedFields) || array_key_exists($originalKey, $newUserAttributes)) {
                continue;
            }

            $transformed = $this->replaceCharacters('$', '_', [$originalKey => $originalValue]);
            $dbKey = array_key_first($transformed);

            if ($dbKey && ! array_key_exists($dbKey, $record) && ! in_array($dbKey, $protectedFields)) {
                $unsetFields[$dbKey] = '';
            }
        }

        return $unsetFields;
    }
}
