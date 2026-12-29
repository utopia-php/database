<?php

namespace Utopia\Database;

use DateTime as NativeDateTime;
use DateTimeZone;
use Exception;
use Swoole\Coroutine;
use Throwable;
use Utopia\Cache\Cache;
use Utopia\Console;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Adapter\Profile;
use Utopia\Database\Cache\Invalidator;
use Utopia\Database\Cache\Query as ResultCache;
use Utopia\Database\Cache\Scope;
use Utopia\Database\Event\Domain;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Character as CharacterException;
use Utopia\Database\Exception\Conflict as ConflictException;
use Utopia\Database\Exception\Dependency as DependencyException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Operator as OperatorException;
use Utopia\Database\Exception\Order as OrderException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Refused as RefusedException;
use Utopia\Database\Exception\Relationship as RelationshipException;
use Utopia\Database\Exception\Restricted as RestrictedException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Timeout as TimeoutException;
use Utopia\Database\Exception\Truncate as TruncateException;
use Utopia\Database\Exception\Type as TypeException;
use Utopia\Database\Exception\Unconfirmed as UnconfirmedException;
use Utopia\Database\Filter\Codec;
use Utopia\Database\Filter\Registry;
use Utopia\Database\Hook\Lifecycle;
use Utopia\Database\Hook\Named;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Hook\Selective;
use Utopia\Database\Hook\Transform;
use Utopia\Database\State\Snapshot;
use Utopia\Database\State\Value;
use Utopia\Database\Validator\Authorization;
use Utopia\Database\Validator\BigInt;
use Utopia\Query\Method;
use Utopia\Query\Schema\ColumnType;

class Database
{
    use Trait\Attributes;
    use Trait\Collections;
    use Trait\Cursors;
    use Trait\Databases;
    use Trait\Documents;
    use Trait\Indexes;
    use Trait\Relationships;
    use Trait\Transactions;

    public const int MAX_INT = 2147483647;

    public const int MAX_BIG_INT = PHP_INT_MAX;

    public const float MAX_DOUBLE = PHP_FLOAT_MAX;

    public const int MAX_VECTOR_DIMENSIONS = 16000;

    public const string VECTOR_DISTANCE = Document::DISTANCE;

    public const int MAX_ARRAY_INDEX_LENGTH = 255;

    public const int MAX_UID_DEFAULT_LENGTH = 36;

    public const int MAX_TEXT_BYTES = 65535;

    public const int MAX_MEDIUMTEXT_BYTES = 16777215;

    public const int MAX_LONGTEXT_BYTES = 4294967295;

    public const int MIN_INT = -2147483648;

    public const int DEFAULT_SRID = 4326;

    public const int EARTH_RADIUS = 6371000;

    public const int RELATION_MAX_DEPTH = 3;

    public const int RELATION_QUERY_CHUNK_SIZE = 5000;

    public const string METADATA = '_metadata';

    public const int LENGTH_KEY = 255;

    public const int TTL = 60 * 60 * 24;

    private const string CACHE_EMPTY_MARKER = '$empty';

    /**
     * Failures that fail the same way on every attempt, so withRetries() rethrows them at once: every typed failure
     * of this library except Transaction (and Contention), which another attempt can clear. Mismatch, Unique
     * and Identifier are Duplicates. Unconfirmed is listed because another attempt could write twice.
     *
     * @var list<class-string<Throwable>>
     */
    private const array DETERMINISTIC_FAILURES = [
        AuthorizationException::class,
        CharacterException::class,
        ConflictException::class,
        DependencyException::class,
        DuplicateException::class,
        IndexException::class,
        LimitException::class,
        NotFoundException::class,
        OperatorException::class,
        OrderException::class,
        QueryException::class,
        RefusedException::class,
        RelationshipException::class,
        RestrictedException::class,
        StructureException::class,
        TimeoutException::class,
        TruncateException::class,
        TypeException::class,
        UnconfirmedException::class,
    ];

    public const int BATCH_SIZE = 1_000;

    public const int CURSOR_BATCH_SIZE = 100;

    /**
     * @var list<string>
     */
    public const array DEFAULT_FILTERS = [
        Filter::Json->value,
        Filter::Datetime->value,
        ColumnType::Point->value,
        ColumnType::Linestring->value,
        ColumnType::Polygon->value,
        ColumnType::Vector->value,
        ColumnType::Object->value,
    ];

    public const array INTERNAL_ATTRIBUTE_KEYS = [
        Storage::UID,
        Storage::CREATED_AT,
        Storage::UPDATED_AT,
        Storage::PERMISSIONS,
    ];

    public const array INTERNAL_INDEXES = [
        Storage::SEQUENCE,
        Storage::UID,
        Storage::CREATED_AT,
        Storage::UPDATED_AT,
        Storage::INDEX_PERMISSIONS_ID,
        Storage::PERMISSIONS,
    ];

    /**
     * The optional adapter features a profile records.
     */
    private const array FEATURES = [
        Feature\Casting::class,
        Feature\Connection::class,
        Feature\QueryBuilder::class,
        Feature\RawQuery::class,
        Feature\Relationships::class,
        Feature\Schemaless::class,
        Feature\Spatial::class,
        Feature\Timeouts::class,
        Feature\Upserts::class,
    ];

    private const string COLLECTION_NAME = Collection::NAME;

    private const string COLLECTION_ATTRIBUTES = Collection::ATTRIBUTES;

    private const string COLLECTION_INDEXES = Collection::INDEXES;

    private const string COLLECTION_DOCUMENT_SECURITY = Collection::DOCUMENT_SECURITY;

    /**
     * Keys of a collection definition that createCollection() sets itself rather than carrying over as metadata.
     */
    private const array COLLECTION_RESERVED_KEYS = [
        Document::ID => true,
        Document::SEQUENCE => true,
        Document::COLLECTION => true,
        Document::TENANT => true,
        Document::CREATED_AT => true,
        Document::UPDATED_AT => true,
        Document::PERMISSIONS => true,
        self::COLLECTION_NAME => true,
        self::COLLECTION_ATTRIBUTES => true,
        self::COLLECTION_INDEXES => true,
        self::COLLECTION_DOCUMENT_SECURITY => true,
    ];

    protected Adapter $adapter;

    protected Cache $cache;

    protected string $cacheName = Scope::NAME;

    /**
     * @var array<string, array{encode: callable, decode: callable, signature: string}>
     */
    protected static array $filters = [];

    protected static bool $defaultFiltersRegistered = false;

    /**
     * @var array<int, list<Attribute>>
     */
    private static array $internalAttributes = [];

    private static ?Collection $definition = null;

    protected ?Registry $codecs = null;

    /**
     * @var array<Lifecycle>
     */
    protected array $lifecycleHooks = [];

    /**
     * @var array<Hook\Decorator>
     */
    protected array $decorators = [];

    /**
     * @var list<Hook\Nested>
     */
    protected array $nestedHooks = [];

    /**
     * @var list<Hook\Queries>
     */
    protected array $queryHooks = [];

    /**
     * @var list<Hook\Preimages>
     */
    protected array $preimageHooks = [];

    /** @var Value<bool>|null Whether every lifecycle hook is silenced. */
    private ?Value $silenced = null;

    /** @var Value<array<string, true>>|null Names of the silenced lifecycle hooks. */
    private ?Value $silencedListeners = null;

    /** @var array<int, array<string, string>> Pending query-cache tombstones by coroutine id. */
    protected array $queryCacheMutations = [];

    /** @var array<int, array<string, string>> Pending document-cache tombstones by coroutine id. */
    protected array $documentCacheMutations = [];

    /** @var Value<NativeDateTime|null>|null */
    private ?Value $requestTimestamp = null;

    /** @var Value<bool>|null */
    private ?Value $filtering = null;

    /** @var Value<array<string, bool>|null>|null */
    private ?Value $filterExclusions = null;

    /** @var Value<bool>|null */
    private ?Value $validation = null;

    /** @var Value<bool>|null */
    private ?Value $datePreservation = null;

    /** @var Value<bool>|null */
    private ?Value $sequencePreservation = null;

    /** @var Value<bool>|null */
    private ?Value $ignoringDuplicates = null;

    /** @var Value<bool>|null */
    private ?Value $grantChecking = null;

    /** @var Value<bool>|null Whether {@see Hook\Queries} hooks rewrite the queries of reads. */
    private ?Value $rewriting = null;

    protected ?Relationships $relationshipHook = null;

    protected bool $dropUnknownAttributes = false;

    protected int $maxQueryValues = 5000;

    protected bool $migrating = false;

    private ?Profile $profile = null;

    /**
     * List of collections that should be treated as globally accessible
     *
     * @var array<string, bool>
     */
    protected array $globalCollections = [];

    /**
     * Type mapping for collections to custom document classes
     *
     * @var array<string, class-string<Document>>
     */
    protected array $documentTypes = [];

    protected ?ResultCache $queryCache = null;

    protected ?Invalidator $invalidator = null;

    protected ?Profiler $profiler = null;

    private Authorization $authorization;

    /**
     * @param  list<Codec>  $filters  Filters of this handle, which take precedence over the ones addFilter() registers
     *
     * @throws DuplicateException When a filter is named after a built-in one
     */
    public function __construct(
        Adapter $adapter,
        Cache $cache,
        array $filters = [],
    ) {
        $this->adapter = $adapter;
        $this->cache = $cache;
        if ($filters !== []) {
            $this->codecs = new Registry();
            foreach ($filters as $codec) {
                $this->codecs->register($codec);
            }
        }

        $this->setAuthorization(new Authorization());
        $this->documentTypes[self::METADATA] = Collection::class;

        self::registerDefaultFilters();
    }

    protected static function registerDefaultFilters(): void
    {
        if (self::$defaultFiltersRegistered) {
            return;
        }
        self::$defaultFiltersRegistered = true;

        self::addFilter(
            Filter::Json->value,
            /**
             * @return mixed
             */
            static function (mixed $value) {
                $value = ($value instanceof Document) ? $value->getArrayCopy() : $value;

                if (! is_array($value) && ! $value instanceof \stdClass) {
                    return $value;
                }

                return json_encode($value);
            },
            /**
             * @return mixed
             *
             * @throws Exception
             */
            static function (mixed $value, mixed $document = null, mixed $database = null, string $attribute = '') {
                if (! is_string($value)) {
                    return $value;
                }

                $decoded = json_decode($value, true) ?? [];
                if (! is_array($decoded)) {
                    return $decoded;
                }

                /** @var array<string, mixed> $decoded */
                if (array_key_exists(Document::ID, $decoded)) {
                    return Document::fromStorage($decoded);
                }

                $decoded = array_map(static function ($item) {
                    if (! is_array($item) || ! array_key_exists(Document::ID, $item)) {
                        return $item;
                    }
                    /** @var array<string, mixed> $item */

                    return Document::fromStorage($item);
                }, $decoded);

                return $decoded;
            }
        );

        self::addFilter(
            Filter::Datetime->value,
            /**
             * @return mixed
             */
            static function (mixed $value) {
                if (is_null($value)) {
                    return;
                }
                if (! is_string($value)) {
                    return $value;
                }
                try {
                    $value = new NativeDateTime($value);
                    $value->setTimezone(new DateTimeZone(date_default_timezone_get()));

                    return DateTime::format($value);
                } catch (Throwable) {
                    return $value;
                }
            },
            /**
             * @return string|null
             */
            static function (?string $value) {
                return DateTime::formatTz($value);
            }
        );

        self::addFilter(
            ColumnType::Point->value,
            /**
             * An invalid geometry is returned as given, for the structure validator to reject.
             *
             * @return mixed
             */
            static function (mixed $value, Document $document, Database $database) {
                if (! is_array($value) || ! $database->adapter->hasFeature(Feature\Spatial::class)) {
                    return $value;
                }
                /** @var Adapter&Feature\Spatial $adapter */
                $adapter = $database->adapter;

                try {
                    return $adapter->encode($value, ColumnType::Point);
                } catch (StructureException) {
                    return $value;
                }
            },
            /**
             * @return array|null
             */
            static function (?string $value, Document $document, Database $database) {
                if ($value === null) {
                    return null;
                }
                if ($database->adapter->hasFeature(Feature\Spatial::class)) {
                    /** @var Adapter&Feature\Spatial $adapter */
                    $adapter = $database->adapter;

                    return $adapter->decode($value, ColumnType::Point);
                }

                return null;
            }
        );

        self::addFilter(
            ColumnType::Linestring->value,
            /**
             * An invalid geometry is returned as given, for the structure validator to reject.
             *
             * @return mixed
             */
            static function (mixed $value, Document $document, Database $database) {
                if (! is_array($value) || ! $database->adapter->hasFeature(Feature\Spatial::class)) {
                    return $value;
                }
                /** @var Adapter&Feature\Spatial $adapter */
                $adapter = $database->adapter;

                try {
                    return $adapter->encode($value, ColumnType::Linestring);
                } catch (StructureException) {
                    return $value;
                }
            },
            /**
             * @return array|null
             */
            static function (?string $value, Document $document, Database $database) {
                if (is_null($value)) {
                    return null;
                }
                if ($database->adapter->hasFeature(Feature\Spatial::class)) {
                    /** @var Adapter&Feature\Spatial $adapter */
                    $adapter = $database->adapter;

                    return $adapter->decode($value, ColumnType::Linestring);
                }

                return null;
            }
        );

        self::addFilter(
            ColumnType::Polygon->value,
            /**
             * An invalid geometry is returned as given, for the structure validator to reject.
             *
             * @return mixed
             */
            static function (mixed $value, Document $document, Database $database) {
                if (! is_array($value) || ! $database->adapter->hasFeature(Feature\Spatial::class)) {
                    return $value;
                }
                /** @var Adapter&Feature\Spatial $adapter */
                $adapter = $database->adapter;

                try {
                    return $adapter->encode($value, ColumnType::Polygon);
                } catch (StructureException) {
                    return $value;
                }
            },
            /**
             * @return array|null
             */
            static function (?string $value, Document $document, Database $database) {
                if (is_null($value)) {
                    return null;
                }
                if ($database->adapter->hasFeature(Feature\Spatial::class)) {
                    /** @var Adapter&Feature\Spatial $adapter */
                    $adapter = $database->adapter;

                    return $adapter->decode($value, ColumnType::Polygon);
                }

                return null;
            }
        );

        self::addFilter(
            ColumnType::Vector->value,
            /**
             * @return mixed
             */
            static function (mixed $value) {
                if (! \is_array($value)) {
                    return $value;
                }
                if (! \array_is_list($value)) {
                    return $value;
                }
                foreach ($value as $item) {
                    if (! \is_int($item) && ! \is_float($item)) {
                        return $value;
                    }
                }

                /** @var array<int|float> $value */
                return \json_encode(\array_map(fn (int|float $v): float => (float) $v, $value));
            },
            /**
             * @return array|null
             */
            static function (?string $value) {
                if (is_null($value)) {
                    return null;
                }
                $decoded = self::decodeObject($value);

                return is_array($decoded) || $decoded instanceof \stdClass ? $decoded : $value;
            }
        );

        self::addFilter(
            ColumnType::Object->value,
            /**
             * @return mixed
             */
            static function (mixed $value) {
                if (! \is_array($value) && ! $value instanceof \stdClass) {
                    return $value;
                }

                return \json_encode($value);
            },
            /**
             * @return array|null
             */
            static function (mixed $value) {
                if (is_null($value)) {
                    return;
                }
                // can be non string in case of mongodb as it stores the value as object
                if (! is_string($value)) {
                    return $value;
                }
                $decoded = self::decodeObject($value);

                return is_array($decoded) || $decoded instanceof \stdClass ? $decoded : $value;
            }
        );
    }

    private static function decodeObject(string $value): mixed
    {
        if (preg_match('/\{\s*\}/', $value) === 0) {
            return json_decode($value, true);
        }

        return self::toAssociative(json_decode($value));
    }

    private static function toAssociative(mixed $value): mixed
    {
        if ($value instanceof \stdClass) {
            $properties = (array)$value;

            return $properties === [] ? $value : array_map(self::toAssociative(...), $properties);
        }

        if (is_array($value)) {
            return array_map(self::toAssociative(...), $value);
        }

        return $value;
    }

    private static function valuesEqual(mixed $value, mixed $old): bool
    {
        if ($value instanceof \stdClass && $old instanceof \stdClass) {
            return self::valuesEqual((array)$value, (array)$old);
        }

        if ($value instanceof Document && $old instanceof Document) {
            return self::valuesEqual($value->getArrayCopy(), $old->getArrayCopy());
        }

        if (is_array($value) && is_array($old)) {
            if (array_keys($value) !== array_keys($old)) {
                return false;
            }

            foreach ($value as $key => $item) {
                if (!self::valuesEqual($item, $old[$key])) {
                    return false;
                }
            }

            return true;
        }

        return $value === $old;
    }

    /**
     * @throws DatabaseException
     */
    public function setDatabase(string $name): static
    {
        $this->adapter->setDatabase($name);

        return $this;
    }

    /**
     * @throws DatabaseException
     */
    public function getDatabase(): string
    {
        return $this->adapter->getDatabase();
    }

    /**
     * @return $this
     *
     * @throws DatabaseException
     */
    public function setNamespace(string $namespace): static
    {
        $this->adapter->setNamespace($namespace);

        return $this;
    }

    public function getNamespace(): string
    {
        return $this->adapter->getNamespace();
    }

    /**
     * The type of the internal sequence: integer on SQL, uuid7 on MongoDB.
     */
    public function getIdAttributeType(): ColumnType
    {
        return $this->adapter->limits()->idType;
    }

    /**
     * The adapter's limits and capabilities and this database's mode, built once and rebuilt when
     * shared tables, migration or the schemaless mode change. DefinedAttributes is asked of the
     * adapter on every check, as the database asks it.
     */
    public function profile(): Profile
    {
        if ($this->profile !== null) {
            return $this->profile;
        }

        $adapter = $this->adapter;
        $capabilities = \array_filter(
            Capability::cases(),
            static fn (Capability $capability): bool => $capability !== Capability::DefinedAttributes && $adapter->supports($capability),
        );

        return $this->profile = new Profile(
            $adapter->limits(),
            \array_values($capabilities),
            \array_values(\array_filter(self::FEATURES, $adapter->hasFeature(...))),
            $adapter->hasSharedTables(),
            $this->migrating,
            static fn (): bool => $adapter->supports(Capability::DefinedAttributes),
        );
    }

    /**
     * Turn the adapter's schemaless mode on or off. An adapter without a schemaless mode always
     * enforces its schema, so it only accepts false.
     *
     * @throws DatabaseException
     */
    public function setSchemaless(bool $schemaless): static
    {
        if ($this->adapterHasFeature(Feature\Schemaless::class)) {
            $this->adapter->setSchemaless($schemaless);
        } elseif ($schemaless) {
            throw new DatabaseException('Adapter does not support schemaless');
        }

        $this->resetProfile();

        return $this;
    }

    private function resetProfile(): void
    {
        $this->profile = null;
        $this->documentsValidatorCache = [];
    }

    public function getAdapter(): Adapter
    {
        return $this->adapter;
    }

    /**
     * Pool answers for the adapter it borrows without implementing the Feature interface, but declares every
     * Feature method, so a true answer makes those methods callable on the adapter either way.
     *
     * @template T of object
     *
     * @param  class-string<T>  $feature
     *
     * @phpstan-assert-if-true T $this->adapter
     */
    private function adapterHasFeature(string $feature): bool
    {
        return $this->adapter->hasFeature($feature);
    }

    /**
     * Get a utopia-php/query Builder over a collection's table, for statements the document API
     * cannot express. Its statements run as written: they check no permissions, read past and never
     * purge the document and query caches (purgeCachedDocument() what they change), keep no `_perms`
     * rows, validate nothing and run no hooks or events, so a Mirror does not replicate them. It is
     * therefore only handed out, and its statements only run, while authorization is disabled:
     * inside getAuthorization()->skip().
     *
     * Skipping authorization lifts permissions, never tenancy: under shared tables every statement
     * stays within the tenant selected when the builder was handed out (see SQL::builder() for
     * what that covers). Another tenant's rows are read by selecting that tenant, with setTenant()
     * or withTenant().
     *
     * $alias names the collection's table in the statement, and is the name its tenant condition and a right
     * or full outer join pair with. The builder reads this collection only, and its join methods take
     * collection ids too.
     *
     * @throws AuthorizationException While authorization is enabled
     * @throws DatabaseException When the adapter has no query builder, or hands out one with no scope
     */
    public function from(string $collection, string $alias = ''): \Utopia\Query\Builder
    {
        $this->requireSkippedAuthorization();

        if (! $this->adapterHasFeature(Feature\QueryBuilder::class)) {
            throw new DatabaseException('Query builder is not supported by this adapter');
        }

        $builder = $this->adapter->builder();
        if (! $builder->isScoped()) {
            throw new DatabaseException('The adapter handed out a query builder with no scope');
        }
        $builder->from($collection, $alias);
        $builder->setExecutor($this->runStatement(...));

        return $builder;
    }

    public function schema(): \Utopia\Query\Schema
    {
        if (! $this->adapterHasFeature(Feature\QueryBuilder::class)) {
            throw new DatabaseException('Schema builder is not supported by this adapter');
        }

        $schema = $this->adapter->schema();
        $schema->setExecutor($this->runStatement(...));

        return $schema;
    }

    /**
     * Run a read as written, with everything from() says it bypasses; a builder runs its SELECT.
     *
     * @return list<Document> The rows the read returns
     * @throws AuthorizationException While authorization is enabled
     * @throws DatabaseException When the adapter cannot run raw statements
     */
    public function query(\Utopia\Query\Builder|\Utopia\Query\Builder\Statement $query): array
    {
        $this->requireSkippedAuthorization();

        if (! $this->adapterHasFeature(Feature\RawQuery::class)) {
            throw new DatabaseException('Raw queries are not supported by this adapter');
        }

        $statement = self::statement($query);

        return \array_values($this->adapter->rawQuery($statement->query, $statement->bindings));
    }

    /**
     * Run a write as written, with everything from() says it bypasses.
     *
     * @return int How many rows the write changed
     * @throws AuthorizationException While authorization is enabled
     * @throws DatabaseException When the adapter cannot run raw statements
     */
    public function mutate(\Utopia\Query\Builder|\Utopia\Query\Builder\Statement $query): int
    {
        $this->requireSkippedAuthorization();

        if (! $this->adapterHasFeature(Feature\RawQuery::class)) {
            throw new DatabaseException('Raw queries are not supported by this adapter');
        }

        $statement = self::statement($query);

        return $this->adapter->rawMutation($statement->query, $statement->bindings);
    }

    /**
     * The executor of from() and schema(): a statement the builder marks read-only is a read.
     *
     * @return list<Document>|int
     */
    private function runStatement(\Utopia\Query\Builder\Statement $statement): array|int
    {
        return $statement->readOnly ? $this->query($statement) : $this->mutate($statement);
    }

    private static function statement(\Utopia\Query\Builder|\Utopia\Query\Builder\Statement $query): \Utopia\Query\Builder\Statement
    {
        return $query instanceof \Utopia\Query\Builder\Statement ? $query : $query->build();
    }

    /**
     * @throws AuthorizationException
     */
    private function requireSkippedAuthorization(): void
    {
        if ($this->authorization->getStatus()) {
            throw new AuthorizationException('The query builder bypasses permissions, caches and events: build and run it inside getAuthorization()->skip()');
        }
    }

    /**
     * Use these filters on this handle instead of the ones it was constructed with. They take precedence over the
     * ones addFilter() registers, and the handles sharing the registry see what is registered on it later.
     */
    public function setFilters(Registry $filters): static
    {
        $this->codecs = $filters;

        return $this;
    }

    public function getFilters(): Registry
    {
        return $this->codecs ??= new Registry();
    }

    /**
     * Cache find() results in the query cache, keyed by this database's cache name and timed by its writer timeout
     * on each call, so the query cache may be shared with other databases; null stops caching them.
     */
    public function setQueryCache(?ResultCache $queryCache): static
    {
        $this->invalidator = null;
        $this->queryCache = $queryCache;

        if ($queryCache !== null) {
            $this->invalidator = new Invalidator($queryCache);
        }

        return $this;
    }

    public function getQueryCache(): ?ResultCache
    {
        return $this->queryCache;
    }

    /**
     * Record the queries the adapter runs in getProfiler(), or stop recording them.
     */
    public function setProfiling(bool $profiling): static
    {
        if (! $profiling) {
            $this->profiler?->disable();
            $this->adapter->setProfiler(null);

            return $this;
        }

        $this->profiler ??= new Profiler();
        $this->profiler->enable();
        $this->adapter->setProfiler($this->profiler);

        return $this;
    }

    public function isProfiling(): bool
    {
        return $this->profiler?->isEnabled() ?? false;
    }

    public function getProfiler(): ?Profiler
    {
        return $this->profiler;
    }

    /**
     * @return $this
     */
    public function setCache(Cache $cache): static
    {
        $this->cache = $cache;

        return $this;
    }

    public function getCache(): Cache
    {
        return $this->cache;
    }

    /**
     * @return $this
     */
    public function setCacheName(string $name): static
    {
        $this->cacheName = $name;

        return $this;
    }

    public function getCacheName(): string
    {
        return $this->cacheName;
    }

    public function setSharedTables(bool $sharedTables): static
    {
        $this->adapter->setSharedTables($sharedTables);
        $this->resetProfile();

        return $this;
    }

    /**
     * Whether tenants share tables, told apart by the tenant column.
     */
    public function hasSharedTables(): bool
    {
        return $this->adapter->hasSharedTables();
    }

    public function setTenant(int|string|null $tenant): static
    {
        $this->adapter->setTenant($tenant);

        return $this;
    }

    public function getTenant(): int|string|null
    {
        return $this->adapter->getTenant();
    }

    /**
     * Execute a callback with a specific tenant. Scoped to the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withTenant(int|string|null $tenant, callable $callback): mixed
    {
        return $this->adapter->withTenant($tenant, $callback);
    }

    public function setTenantPerDocument(bool $enabled): static
    {
        $this->adapter->setTenantPerDocument($enabled);

        return $this;
    }

    /**
     * Whether a document carries its own tenant instead of the handle's.
     */
    public function isTenantPerDocument(): bool
    {
        return $this->adapter->isTenantPerDocument();
    }

    public function setAuthorization(Authorization $authorization): static
    {
        $this->adapter->setAuthorization($authorization);
        $this->authorization = $authorization;

        return $this;
    }

    public function getAuthorization(): Authorization
    {
        return $this->authorization;
    }

    /**
     * @throws Exception
     */
    public function setTimeout(int $milliseconds, Event $event = Event::All): static
    {
        if (! $this->adapterHasFeature(Feature\Timeouts::class)) {
            throw new DatabaseException('Adapter does not support timeouts');
        }

        $this->adapter->setTimeout($milliseconds, $event);

        return $this;
    }

    public function clearTimeout(Event $event = Event::All): void
    {
        if (! $this->adapterHasFeature(Feature\Timeouts::class)) {
            throw new DatabaseException('Adapter does not support timeouts');
        }

        $this->adapter->clearTimeout($event);
    }

    /**
     * Set whether to preserve original date values instead of overwriting with current timestamps.
     *
     * @return $this
     */
    public function setPreserveDates(bool $preserve): static
    {
        $this->datePreservation()->set($preserve);

        return $this;
    }

    public function isDroppingUnknownAttributes(): bool
    {
        return $this->dropUnknownAttributes;
    }

    /**
     * Drop attributes missing from the collection schema instead of rejecting the write.
     *
     * Enable this where the schema is owned by the application rather than the caller, so a
     * deploy that writes an attribute before its migration has run degrades to a warning
     * instead of failing every write.
     */
    public function setDropUnknownAttributes(bool $drop): static
    {
        $this->dropUnknownAttributes = $drop;

        return $this;
    }

    public function isPreservingDates(): bool
    {
        return $this->datePreservation()->get();
    }

    /**
     * Run the callback with date preservation on or off for the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withPreserveDates(bool $preserve, callable $callback): mixed
    {
        return $this->datePreservation()->with($preserve, $callback);
    }

    /**
     * Run the callback with creates that hit an existing id or unique key skipping that document instead of
     * failing, for the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function ignoreDuplicates(callable $callback): mixed
    {
        return $this->ignoringDuplicates()->with(true, $callback);
    }

    /**
     * Set whether to preserve original sequence values instead of auto-generating them.
     *
     * @return $this
     */
    public function setPreserveSequence(bool $preserve): static
    {
        $this->sequencePreservation()->set($preserve);

        return $this;
    }

    public function isPreservingSequence(): bool
    {
        return $this->sequencePreservation()->get();
    }

    /**
     * Run the callback with sequence preservation on or off for the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withPreserveSequence(bool $preserve, callable $callback): mixed
    {
        return $this->sequencePreservation()->with($preserve, $callback);
    }

    /**
     * Set whether, while authorization is enabled, a related document given as a document to createDocument(),
     * createDocuments(), updateDocument(), upsertDocument(), upsertDocuments(), authorizeCreate(), authorizeUpdate()
     * or authorizeGrants() may only add permissions for roles the caller holds, as deep as the write relates it. Permissions it already
     * has may be sent back, and permissions it inherits from its parent are never checked. Malformed permissions
     * throw a structure exception and an unheld role an authorization exception, before anything is written.
     * While it is on, updateDocuments() refuses a related document given as a document with a relationship
     * exception, as it is not checked there.
     *
     * createDocument() and updateDocument() read the permissions a related document already has locked, in the
     * transaction that writes it. createDocuments(), upsertDocument() and upsertDocuments() write related documents
     * before the transaction of the documents relating them, so they read them without a lock: a change committed
     * between the check and the related write is not seen. A Mirror checks on its source only.
     *
     * @return $this
     */
    public function setCheckGrants(bool $check): static
    {
        $this->grantChecking()->set($check);

        return $this;
    }

    public function isCheckingGrants(): bool
    {
        return $this->grantChecking()->get();
    }

    /**
     * Run the callback with the grant check on related documents on or off for the calling coroutine and the
     * coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withCheckGrants(bool $check, callable $callback): mixed
    {
        return $this->grantChecking()->with($check, $callback);
    }

    /**
     * Set the migration mode flag, which relaxes certain constraints during data migrations.
     *
     * @return $this
     */
    public function setMigrating(bool $migrating): static
    {
        $this->migrating = $migrating;
        $this->resetProfile();

        return $this;
    }

    public function isMigrating(): bool
    {
        return $this->migrating;
    }

    /**
     * Set the maximum number of values allowed in a single query (e.g., IN clauses).
     *
     * @return $this
     */
    public function setMaxQueryValues(int $max): static
    {
        if ($this->maxQueryValues !== $max) {
            // Validator cache key encodes maxQueryValues; entries built under
            // the previous limit must be discarded so subsequent validation
            // honors the new ceiling.
            $this->documentsValidatorCache = [];
        }

        $this->maxQueryValues = $max;

        return $this;
    }

    public function getMaxQueryValues(): int
    {
        return $this->maxQueryValues;
    }

    /**
     * @param  array<string>  $collections
     * @return $this
     */
    public function setGlobalCollections(array $collections): static
    {
        foreach ($collections as $collection) {
            $this->globalCollections[$collection] = true;
        }

        return $this;
    }

    /**
     * @return array<string>
     */
    public function getGlobalCollections(): array
    {
        return \array_keys($this->globalCollections);
    }

    public function resetGlobalCollections(): void
    {
        $this->globalCollections = [];
    }

    /**
     * @param  string  $className  Fully qualified class name that extends Document
     *
     * @throws DatabaseException
     */
    public function setDocumentType(string $collection, string $className): static
    {
        if (! \class_exists($className)) {
            throw new DatabaseException("Class {$className} does not exist");
        }

        if (! \is_subclass_of($className, Document::class)) {
            throw new DatabaseException("Class {$className} must extend ".Document::class);
        }

        $this->documentTypes[$collection] = $className;

        return $this;
    }

    /**
     * @return class-string<Document>|null
     */
    public function getDocumentType(string $collection): ?string
    {
        return $this->documentTypes[$collection] ?? null;
    }

    public function clearDocumentType(string $collection): void
    {
        unset($this->documentTypes[$collection]);
    }

    /**
     * Clear every document type mapping a caller set; the metadata collection keeps its own.
     */
    public function clearDocumentTypes(): void
    {
        $this->documentTypes = [self::METADATA => Collection::class];
    }

    /**
     * Whether ALTER TABLE statements take LOCK=SHARED, on adapters that support it.
     */
    public function setLocks(bool $locks): static
    {
        if ($this->adapter->supports(Capability::AlterLock)) {
            $this->adapter->setLocks($locks);
        }

        return $this;
    }

    public function setValidation(bool $validation): static
    {
        $this->validation()->set($validation);

        return $this;
    }

    /**
     * Whether documents, queries and schema changes are validated.
     */
    public function isValidating(): bool
    {
        return $this->validation()->get();
    }

    /**
     * Run the callback with validation on or off for the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withValidation(bool $validation, callable $callback): mixed
    {
        return $this->validation()->with($validation, $callback);
    }

    /**
     * Run the callback without validation for the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function skipValidation(callable $callback): mixed
    {
        return $this->withValidation(false, $callback);
    }

    /**
     * Run the callback with no {@see Hook\Queries} hook rewriting the reads it makes, for the calling coroutine and
     * the coroutines it starts. A write makes its own reads under it, so it sees the documents as they are stored.
     *
     * @internal
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function skipQueryHooks(callable $callback): mixed
    {
        return $this->rewriting()->with(false, $callback);
    }

    /**
     * Register a hook into the database pipeline.
     *
     * Dispatches by type:
     * - {@see Hook\Lifecycle} — side effects on database events (auditing, logging); a
     *   {@see Named} one replaces the lifecycle hook registered under its name
     * - {@see Hook\Decorator} — document transformation on read/write results
     * - {@see Hook\Relationships} — relationship resolution and mutation
     * - {@see Hook\Nested} — preparation of each nested related document before a write relates it, run in registration order
     * - {@see Hook\Queries} — rewriting of a read's queries before it validates, resolves or authorizes them, run in registration order
     * - {@see Hook\Preimages} — the rows a committed transaction's writes started from, run in registration order
     * - {@see Hook\Write} — row-level write interception (permissions, tenant)
     * - {@see Hook\Transform} — raw SQL transformation before execution
     * - {@see Invalidator} — the query cache invalidation, replacing the one setQueryCache() made
     *
     * An {@see Hook\Attachable} hook is attached to this database first.
     *
     * @throws DatabaseException When the hook is none of these
     */
    public function addHook(\Utopia\Query\Hook $hook): static
    {
        if (
            ! $hook instanceof Lifecycle
            && ! $hook instanceof Invalidator
            && ! $hook instanceof Hook\Decorator
            && ! $hook instanceof Relationships
            && ! $hook instanceof Hook\Nested
            && ! $hook instanceof Hook\Queries
            && ! $hook instanceof Hook\Preimages
            && ! $hook instanceof Hook\Write
            && ! $hook instanceof Transform
        ) {
            throw new DatabaseException('Unknown hook: '.$hook::class);
        }

        if ($hook instanceof Hook\Attachable) {
            $hook->attach($this);
        }

        if ($hook instanceof Invalidator) {
            $this->invalidator = $hook;
        }

        if ($hook instanceof Lifecycle) {
            $this->registerLifecycleHook($hook);
        }

        if ($hook instanceof Hook\Decorator) {
            $this->decorators[] = $hook;
        }

        if ($hook instanceof Relationships) {
            $this->relationshipHook = $hook;
        }

        if ($hook instanceof Hook\Nested) {
            $this->nestedHooks[] = $hook;
        }

        if ($hook instanceof Hook\Queries) {
            $this->queryHooks[] = $hook;
        }

        if ($hook instanceof Hook\Preimages && ! \in_array($hook, $this->preimageHooks, true)) {
            $this->preimageHooks[] = $hook;
        }

        if ($hook instanceof Hook\Write) {
            $this->adapter->addWriteHook($hook);
        }

        if ($hook instanceof Transform) {
            $this->adapter->addTransform($hook::class, $hook);
        }

        return $this;
    }

    /**
     * Unregister a hook, or with a class-string every hook of that class, from wherever {@see self::addHook()}
     * registered it.
     *
     * A SQL adapter owns its {@see Hook\Tenancy} write hook while shared tables are on and registers it again before
     * its next write, so removing Hook\Tenancy::class lasts only until then.
     *
     * @param  \Utopia\Query\Hook|class-string<\Utopia\Query\Hook>  $hook
     */
    public function removeHook(\Utopia\Query\Hook|string $hook): static
    {
        $kept = \is_string($hook)
            ? static fn (object $registered): bool => ! $registered instanceof $hook
            : static fn (object $registered): bool => $registered !== $hook;

        $this->lifecycleHooks = \array_values(\array_filter($this->lifecycleHooks, $kept));
        $this->decorators = \array_values(\array_filter($this->decorators, $kept));
        $this->nestedHooks = \array_values(\array_filter($this->nestedHooks, $kept));
        $this->queryHooks = \array_values(\array_filter($this->queryHooks, $kept));
        $this->preimageHooks = \array_values(\array_filter($this->preimageHooks, $kept));

        if ($this->invalidator !== null && ! $kept($this->invalidator)) {
            $this->invalidator = null;
        }

        if ($this->relationshipHook !== null && ! $kept($this->relationshipHook)) {
            $this->relationshipHook = null;
        }

        if (\is_string($hook) || $hook instanceof Hook\Write) {
            $this->adapter->removeWriteHook($hook);
        }

        if (\is_string($hook)) {
            $this->adapter->removeTransform($hook);
        } elseif ($hook instanceof Transform) {
            $this->adapter->removeTransform($hook::class);
        }

        return $this;
    }

    private function registerLifecycleHook(Lifecycle $hook): void
    {
        if ($hook instanceof Named) {
            foreach ($this->lifecycleHooks as $index => $registered) {
                if ($registered instanceof Named && $registered->getName() === $hook->getName()) {
                    $this->lifecycleHooks[$index] = $hook;

                    return;
                }
            }
        }

        $this->lifecycleHooks[] = $hook;
    }

    protected function decorateDocument(Event $event, Document $collection, Document $document): Document
    {
        if ($this->decorators === [] || $this->areEventsSilenced()) {
            return $document;
        }

        $collection = $this->unshared($collection);
        foreach ($this->decorators as $decorator) {
            $document = $decorator->decorate($event, $collection, $document);
        }

        return $document;
    }

    /**
     * @param  array<Document>  $documents
     * @return array<Document>
     */
    protected function decorateDocuments(Event $event, Document $collection, array $documents): array
    {
        if ($this->decorators === [] || $this->areEventsSilenced()) {
            return $documents;
        }

        $collection = $this->unshared($collection);
        foreach ($documents as $i => $document) {
            $documents[$i] = $this->decorateDocument($event, $collection, $document);
        }

        return $documents;
    }

    private function unshared(Document $collection): Document
    {
        return $collection === self::$definition ? clone $collection : $collection;
    }

    public function removeTransform(string $name): static
    {
        $this->adapter->removeTransform($name);

        return $this;
    }

    /**
     * Silence lifecycle hooks for calls inside the callback: every hook, or only the
     * {@see Named} hooks listed. A nested silence never narrows the one around it, and
     * silences are scoped to the calling coroutine and the coroutines it starts. A
     * {@see Hook\Preimages} hook is not a lifecycle hook and is not silenced.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @param  array<string>|null  $hooks  Names of the hooks to silence; null silences every hook
     * @return T
     */
    public function silent(callable $callback, ?array $hooks = null): mixed
    {
        if ($hooks !== null) {
            return $this->silenceListeners($callback, $hooks);
        }

        return $this->silenced()->with(true, $callback);
    }

    /**
     * @template T
     *
     * @param  callable(): T  $callback
     * @param  array<string>  $listeners
     * @return T
     */
    private function silenceListeners(callable $callback, array $listeners): mixed
    {
        $silencedListeners = $this->silencedListeners();

        return $silencedListeners->with($silencedListeners->get() + \array_fill_keys($listeners, true), $callback);
    }

    protected function areEventsSilenced(): bool
    {
        return $this->silenced()->get();
    }

    /**
     * @return Value<bool>
     */
    private function silenced(): Value
    {
        return $this->silenced ??= new Value(false);
    }

    /**
     * @return Value<array<string, true>>
     */
    private function silencedListeners(): Value
    {
        if ($this->silencedListeners === null) {
            /** @var Value<array<string, true>> $silencedListeners */
            $silencedListeners = new Value([]);
            $this->silencedListeners = $silencedListeners;
        }

        return $this->silencedListeners;
    }

    /**
     * Capture the authorization status and roles, relationship, silence, tenant and toggle state the calling
     * coroutine sees, so work started elsewhere can run under it with withSnapshot().
     *
     * @internal
     */
    public function snapshot(): Snapshot
    {
        return new Snapshot(
            authorization: $this->authorization->getStatus(),
            roles: $this->authorization->getRoles(),
            relationships: $this->relationshipHook?->isEnabled() ?? true,
            existCheck: $this->relationshipHook?->shouldCheckExist() ?? true,
            population: $this->relationshipHook?->isInBatchPopulation() ?? false,
            silenced: $this->areEventsSilenced(),
            silencedListeners: $this->silencedListeners()->get(),
            tenant: $this->adapter->getTenant(),
            filters: $this->filtering()->get(),
            disabledFilters: $this->filterExclusions()->get(),
            validation: $this->validation()->get(),
            preserveDates: $this->datePreservation()->get(),
            preserveSequence: $this->sequencePreservation()->get(),
            ignoreDuplicates: $this->ignoringDuplicates()->get(),
            requestTimestamp: $this->requestTimestamp()->get(),
            checkGrants: $this->grantChecking()->get(),
            rewriting: $this->rewriting()->get(),
        );
    }

    /**
     * Run the callback under a snapshot's state. The state is scoped to the calling coroutine and the coroutines it
     * starts, so what the callback changes never reaches the coroutine the snapshot was taken in.
     *
     * @internal
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withSnapshot(Snapshot $snapshot, callable $callback): mixed
    {
        $hook = $this->relationshipHook;
        $scoped = fn () => $this->silenced()->with(
            $snapshot->silenced,
            fn () => $this->silencedListeners()->with(
                $snapshot->silencedListeners,
                fn () => $this->withToggles($snapshot, $callback),
            ),
        );

        return $this->authorization->restore(
            $snapshot->authorization,
            $snapshot->roles,
            $hook === null ? $scoped : fn () => $hook->withSnapshot($snapshot, $scoped),
        );
    }

    /**
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    private function withToggles(Snapshot $snapshot, callable $callback): mixed
    {
        $rewritten = fn (): mixed => $this->rewriting()->with($snapshot->rewriting, $callback);
        $checked = fn (): mixed => $this->grantChecking()->with($snapshot->checkGrants, $rewritten);
        $timestamped = fn (): mixed => $this->requestTimestamp()->with($snapshot->requestTimestamp, $checked);
        $deduplicated = fn (): mixed => $this->ignoringDuplicates()->with($snapshot->ignoreDuplicates, $timestamped);
        $sequenced = fn (): mixed => $this->sequencePreservation()->with($snapshot->preserveSequence, $deduplicated);
        $dated = fn (): mixed => $this->datePreservation()->with($snapshot->preserveDates, $sequenced);
        $validated = fn (): mixed => $this->validation()->with($snapshot->validation, $dated);
        $excluded = fn (): mixed => $this->filterExclusions()->with($snapshot->disabledFilters, $validated);
        $filtered = fn (): mixed => $this->filtering()->with($snapshot->filters, $excluded);

        return $this->adapter->withTenant($snapshot->tenant, $filtered);
    }

    /**
     * @return Value<NativeDateTime|null>
     */
    private function requestTimestamp(): Value
    {
        if ($this->requestTimestamp === null) {
            /** @var Value<NativeDateTime|null> $requestTimestamp */
            $requestTimestamp = new Value(null);
            $this->requestTimestamp = $requestTimestamp;
        }

        return $this->requestTimestamp;
    }

    /**
     * @return Value<bool>
     */
    private function filtering(): Value
    {
        return $this->filtering ??= new Value(true);
    }

    /**
     * @return Value<array<string, bool>|null>
     */
    private function filterExclusions(): Value
    {
        if ($this->filterExclusions === null) {
            /** @var Value<array<string, bool>|null> $filterExclusions */
            $filterExclusions = new Value([]);
            $this->filterExclusions = $filterExclusions;
        }

        return $this->filterExclusions;
    }

    /**
     * @return Value<bool>
     */
    private function validation(): Value
    {
        return $this->validation ??= new Value(true);
    }

    /**
     * @return Value<bool>
     */
    private function datePreservation(): Value
    {
        return $this->datePreservation ??= new Value(false);
    }

    /**
     * @return Value<bool>
     */
    private function sequencePreservation(): Value
    {
        return $this->sequencePreservation ??= new Value(false);
    }

    /**
     * @return Value<bool>
     */
    private function ignoringDuplicates(): Value
    {
        return $this->ignoringDuplicates ??= new Value(false);
    }

    /**
     * @return Value<bool>
     */
    private function grantChecking(): Value
    {
        return $this->grantChecking ??= new Value(false);
    }

    /**
     * @return Value<bool>
     */
    private function rewriting(): Value
    {
        return $this->rewriting ??= new Value(true);
    }

    protected function isIgnoringDuplicates(): bool
    {
        return $this->ignoringDuplicates()->get();
    }

    private function getEventContext(): int
    {
        if (! \extension_loaded('swoole')) {
            return -1;
        }

        $context = Coroutine::getCid();

        return \is_int($context) ? $context : -1;
    }

    /**
     * Register a global attribute filter with encode and decode callbacks for data transformation.
     *
     * Both callbacks are called as fn (mixed $value, Document $document, Database $database, string $attribute,
     * string $collection): the value, the document it belongs to, this database, the key of the attribute and the id
     * of its collection. A user-defined callback declaring fewer parameters ignores the rest.
     *
     * The filter named `encrypt` is decoded last, once every other attribute of the document is, and its value is
     * cached as it is stored. While the filters of a document run, the documents they read from this database keep
     * their `encrypt` values as stored: these are decoded in what the filters returned, where a value is still under
     * its attribute in a document or an array with the `$collection` and `$id` it was read with. They cannot write to
     * a collection that has such an attribute, nor page by one with a cursor: that throws. Do so after the read has
     * returned. The decode of `encrypt` itself, and of another filter of the same attribute, get decoded values from
     * what they read, so they are not held to this.
     *
     * @param string $name The unique filter name.
     * @param callable $encode Callback to transform the value before storage.
     * @param callable $decode Callback to transform the value after retrieval.
     */
    public static function addFilter(string $name, callable $encode, callable $decode): void
    {
        self::registerDefaultFilters();

        self::$filters[$name] = [
            'encode' => $encode,
            'decode' => $decode,
            'signature' => self::computeCallableSignature($encode) . ':' . self::computeCallableSignature($decode),
        ];
    }

    private static function computeCallableSignature(callable $callable): string
    {
        if (\is_string($callable)) {
            return $callable;
        }

        if (\is_array($callable)) {
            $class = \is_object($callable[0]) ? \get_class($callable[0]) : $callable[0];
            return $class . '::' . $callable[1];
        }

        $reflection = new \ReflectionFunction(\Closure::fromCallable($callable));

        return ($reflection->getFileName() ?: 'unknown').':'.$reflection->getStartLine();
    }

    public function setFiltering(bool $filtering): static
    {
        $this->filtering()->set($filtering);

        return $this;
    }

    /**
     * Whether attribute filters encode values before they are stored and decode them after they are read.
     */
    public function isFiltering(): bool
    {
        return $this->filtering()->get();
    }

    /**
     * Run the callback with filtering on or off for the calling coroutine and the coroutines it starts. Given
     * filter names, filtering stays as it is and only the named filters are turned off (they become the ones
     * turned off) or back on.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @param  array<string>|null  $filters
     * @return T
     */
    public function withFiltering(bool $filtering, callable $callback, ?array $filters = null): mixed
    {
        if (empty($filters)) {
            return $this->filtering()->with($filtering, $callback);
        }

        $named = \array_fill_keys($filters, true);
        $excluded = $filtering ? \array_diff_key($this->filterExclusions()->get() ?? [], $named) : $named;

        return $this->filtering()->with(
            $this->filtering()->get(),
            fn (): mixed => $this->filterExclusions()->with($excluded, $callback),
        );
    }

    /**
     * Run the callback without filters, or without the named ones, for the calling coroutine and the coroutines it
     * starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @param  array<string>|null  $filters
     * @return T
     */
    public function skipFilters(callable $callback, ?array $filters = null): mixed
    {
        return $this->withFiltering(false, $callback, $filters);
    }

    /**
     * @param  bool  $applyDefaults  Whether to apply default values to null attributes
     *
     * @throws DatabaseException
     */
    public function encode(Document $collection, Document $document, bool $applyDefaults = true): Document
    {
        $known = [];

        foreach (Collection::fromDocument($collection)->attributesWith($this->internalAttributes()) as $attribute) {
            $key = $attribute->key;
            $array = $attribute->array;
            $default = $attribute->default;
            $filters = $attribute->filters;
            $known[$key] = true;
            $exists = $document->offsetExists($key);
            $value = $exists ? $document[$key] : null;

            if (($key === Document::CREATED_AT || $key === Document::UPDATED_AT) && \is_string($value) && empty($value)) {
                $document->setAttribute($key, null);

                continue;
            }

            if ($key === Document::PERMISSIONS) {
                continue;
            }

            // Continue on optional param with no default
            if (! $exists && $default === null) {
                continue;
            }

            if ($value instanceof Operator) {
                continue;
            }

            if ($value === null && $default !== null) {
                // Skip applying defaults during updates to avoid resetting unspecified attributes
                if (! $applyDefaults) {
                    continue;
                }
                $value = ($array) ? $default : [$default];
            } else {
                $value = ($array) ? $value : [$value];
            }

            if ($value === null) {
                continue;
            }

            /** @var array<int|string, mixed> $value */
            if (! empty($filters)) {
                foreach ($value as $index => $node) {
                    if ($node !== null) {
                        foreach ($filters as $filter) {
                            $node = $this->encodeAttribute($filter, $node, $document, $key, $collection->getId());
                        }
                        $value[$index] = $node;
                    }
                }
            }

            if (! $array) {
                $value = $value[0];
            }
            $document->setAttribute($key, $value);
        }

        return $this->removeUnknownAttributes($collection, $document, $known);
    }

    /**
     * Remove attributes the collection schema does not declare.
     *
     * Used ahead of change detection on update and upsert so a dropped key is not
     * counted as a write. encode() also calls this once it has collected the known
     * set while iterating the schema.
     *
     * The metadata collection drops whatever the flag says. Its schema is declared in code,
     * so a key it does not declare is never the caller's data: it is a physical column this
     * version knows nothing about, which a read hands back regardless because the adapter
     * selects every column. Left on the document it fails structure validation on the way
     * back, and takes the schema operation with it -- so a deployment that predates a column
     * could not add one to a table that already had it, which is the order a rollout wants.
     * The caller's own tables still honour the flag, because a key they sent that this schema
     * does not declare may well be data worth refusing rather than discarding.
     *
     * @param  array<string, true>|null  $known  Attribute ids already collected
     */
    protected function removeUnknownAttributes(Document $collection, Document $document, ?array $known = null): Document
    {
        if (! $this->adapter->supports(Capability::DefinedAttributes)) {
            return $document;
        }

        if (! $this->dropUnknownAttributes && $collection->getId() !== self::METADATA) {
            return $document;
        }

        if ($known === null) {
            $known = [];
            foreach (Collection::fromDocument($collection)->attributes() as $attribute) {
                $known[$attribute->key] = true;
            }
        }

        $dropped = [];
        $documentKeys = [];
        foreach ($document as $key => $value) {
            $documentKeys[] = (string) $key;
        }

        foreach ($documentKeys as $key) {
            if (\str_starts_with($key, '$') || isset($known[$key])) {
                continue;
            }

            $dropped[] = $key;
            $document->removeAttribute($key);
        }

        if (! empty($dropped)) {
            Console::warning(
                'Dropped unknown attributes "'.\implode('", "', $dropped).'" from collection "'.$collection->getId().'"'
                .($this->adapter->getTenant() === null ? '' : ' on tenant '.$this->adapter->getTenant())
            );
        }

        return $document;
    }

    /**
     * @param  array<string>  $selections
     *
     * @throws DatabaseException
     */
    public function decode(Document $collection, Document $document, array $selections = []): Document
    {
        $outer = $this->deferredTo();
        $encrypted = $outer ?? new \Utopia\Database\Cache\Encrypted();
        $deferred = $this->decodeDeferred($collection, $document, $selections, $encrypted);

        return $outer === null
            ? $this->decrypt($document, $encrypted->find($document, $deferred), $collection->getId())
            : $document;
    }

    /**
     * What the documents a filter reads leave their encrypted values to while it decodes, null when none does.
     *
     * @var Value<\Utopia\Database\Cache\Encrypted|null>|null
     */
    private ?Value $deferral = null;

    /**
     * @return Value<\Utopia\Database\Cache\Encrypted|null>
     */
    private function deferral(): Value
    {
        if ($this->deferral === null) {
            /** @var Value<\Utopia\Database\Cache\Encrypted|null> $deferral */
            $deferral = new Value(null);
            $this->deferral = $deferral;
        }

        return $this->deferral;
    }

    /**
     * Whether a filter decodes a document. Shared by every database, as the filter may write through another one what
     * it read through this one; each coroutine has its own.
     *
     * @var Value<bool>|null
     */
    private static ?Value $decoding = null;

    /**
     * @return Value<bool>
     */
    private static function decoding(): Value
    {
        if (self::$decoding === null) {
            /** @var Value<bool> $decoding */
            $decoding = new Value(false);
            self::$decoding = $decoding;
        }

        return self::$decoding;
    }

    /**
     * What a read now leaves its encrypted values to, null when it decodes them: outside a filter, and in the decode
     * of `encrypt`, which may write what it reads.
     */
    private function deferredTo(): ?\Utopia\Database\Cache\Encrypted
    {
        return self::decoding()->get() ? $this->deferral()->get() : null;
    }

    /**
     * Refuse a cursor to page by an encrypted attribute while a filter decodes a document: the cursor holds its value
     * as stored, and would be encoded once more.
     *
     * @param  array<string>  $orderAttributes
     *
     * @throws \Utopia\Database\Exception\Order
     */
    private function assertCursorIsDecoded(Document $collection, array $orderAttributes): void
    {
        if (! self::decoding()->get()) {
            return;
        }

        foreach (Collection::fromDocument($collection)->attributes() as $attribute) {
            if (\in_array($attribute->key, $orderAttributes, true) && \in_array(\Utopia\Database\Cache\Encrypted::FILTER, $attribute->filters, true)) {
                throw new \Utopia\Database\Exception\Order("Cannot use a cursor ordered by encrypted attribute \"{$attribute->key}\" while a filter decodes a document. Page after the read has returned.", attribute: $attribute->key);
            }
        }
    }

    /**
     * Refuse a write to a collection with encrypted attributes while a filter decodes a document: what the filter
     * read holds these values as stored, and the write would encode them once more.
     *
     * @throws DatabaseException
     */
    private function assertWritable(Document $collection): void
    {
        if (! self::decoding()->get()) {
            return;
        }

        foreach (Collection::fromDocument($collection)->attributes() as $attribute) {
            if (\in_array(\Utopia\Database\Cache\Encrypted::FILTER, $attribute->filters, true)) {
                throw new DatabaseException("Cannot write to collection \"{$collection->getId()}\" while a filter decodes a document: attribute \"{$attribute->key}\" is encrypted. Write after the read has returned.");
            }
        }
    }

    /**
     * Told when the callback of a withCache() decodes encrypted values, null outside one. Shared by every database, as
     * the callback may read through another one; each coroutine has its own.
     *
     * @var Value<\Utopia\Database\Cache\Encrypted|null>|null
     */
    private static ?Value $decryptedReads = null;

    /**
     * @return Value<\Utopia\Database\Cache\Encrypted|null>
     */
    private static function decryptedReads(): Value
    {
        if (self::$decryptedReads === null) {
            /** @var Value<\Utopia\Database\Cache\Encrypted|null> $decryptedReads */
            $decryptedReads = new Value(null);
            self::$decryptedReads = $decryptedReads;
        }

        return self::$decryptedReads;
    }

    /**
     * Decode a document in place but for the values of `encrypt` filters, in what its filters read too. Returns its own
     * attributes left as stored, and the names of the ones an application's filter decoded, which may embed others.
     *
     * The classes of the cache are named in full here: an import would move the lines of the default filters, which are
     * part of every cache field.
     *
     * @param  array<string>  $selections
     * @param  \Utopia\Database\Cache\Encrypted  $encrypted  Told of the values left as stored
     * @return array{attributes: array<string, array{filters: list<string>, array: bool}>, embedding: list<string>}
     *
     * @throws DatabaseException
     */
    private function decodeDeferred(Document $collection, Document $document, array $selections, \Utopia\Database\Cache\Encrypted $encrypted): array
    {
        $allAttributes = Collection::fromDocument($collection)->attributes();

        $attributes = [];
        $relationships = [];
        foreach ($allAttributes as $attribute) {
            if ($attribute->relationship !== null) {
                $relationships[] = $attribute;
            } else {
                $attributes[] = $attribute;
            }
        }

        $filteredValue = [];
        $relationshipKeys = [];

        if (! empty($relationships)) {
            $documentArray = (array) $document;
            foreach ($relationships as $relationship) {
                $key = $relationship->key;
                $relationshipKeys[$key] = true;
                $filteredKey = $this->adapter->filter($key);

                if (
                    \array_key_exists($key, $documentArray)
                    || \array_key_exists($filteredKey, $documentArray)
                ) {
                    $value = $document->getAttribute($key);
                    $value ??= $document->getAttribute($filteredKey);
                    $document->removeAttribute($filteredKey);
                    $document->setAttribute($key, $value);
                }
            }
        }

        $internalKeys = [];

        foreach ($this->internalAttributes() as $attribute) {
            $attributes[] = $attribute;
            $internalKeys[$attribute->key] = true;
        }

        $hasSelections = ! empty($selections);
        $selectAll = $hasSelections && \in_array('*', $selections, true);
        $selectionsMap = ($hasSelections && ! $selectAll)
            ? \array_fill_keys($selections, true)
            : null;

        $filtering = null;
        $disabledFilters = null;
        $undecoded = [];
        $deferred = [];
        $embedding = [];

        $hasRelationshipSelections = false;
        if ($selectionsMap !== null && $relationshipKeys !== []) {
            foreach ($selections as $selection) {
                $dot = \strpos($selection, '.');
                if ($dot !== false && isset($relationshipKeys[\substr($selection, 0, $dot)])) {
                    $hasRelationshipSelections = true;
                    break;
                }
            }
        }

        foreach ($attributes as $attribute) {
            $key = $attribute->key;
            if ($key === Document::PERMISSIONS) {
                continue;
            }

            $array = $attribute->array;
            $filters = $attribute->filters;
            $value = $document->getAttribute($key);

            // filter() strips the leading "$" off an internal key, leaving a name a user
            // attribute is allowed to have ("$collection" -> "collection"). An internal value
            // never reaches the document under that name, so the alias lookup below has
            // nothing of its own to find and can only steal the user's attribute.
            if (\is_null($value) && ! isset($internalKeys[$key])) {
                $filteredKey = $this->adapter->filter($key);
                $value = $document->getAttribute($filteredKey);

                if ($filteredKey !== $key && $document->offsetExists($filteredKey)) {
                    $document->removeAttribute($filteredKey);
                }
            }

            // Skip decoding for Operator objects (shouldn't happen, but safety check)
            if ($value instanceof Operator) {
                continue;
            }

            $value = ($array) ? $value : [$value];
            $value = (is_null($value)) ? [] : $value;

            /** @var array<int|string, mixed> $value */
            $selected = ! $hasSelections
                || $selectAll
                || ($selectionsMap !== null && isset($selectionsMap[$key]));

            if ($filters !== [] && ($selected || $hasRelationshipSelections)) {
                $filtering ??= $this->filtering()->get();
                $disabledFilters ??= $this->filterExclusions()->get() ?? [];
                $active = $filtering ? self::activeFilters($filters, $disabledFilters) : [];

                if (\in_array(\Utopia\Database\Cache\Encrypted::FILTER, $active, true)) {
                    if ($value !== []) {
                        $deferred[$key] = ['filters' => $active, 'array' => $array];
                    }
                } elseif ($active !== []) {
                    $stored = $value;
                    $decode = fn (): array => $this->decodeNodes($active, $value, $document, $key, $collection->getId());
                    if (self::canReturnDocuments($active)) {
                        $embedding[] = $key;
                        [$value, $failed] = self::decoding()->with(true, fn (): array => $this->deferral()->with($encrypted, $decode));
                    } else {
                        [$value, $failed] = $decode();
                    }
                    if ($failed) {
                        $undecoded[$key] = $array ? $stored : $stored[0];
                    }
                }
            }

            $resolved = $array ? $value : $value[0];
            $filteredValue[$key] = $resolved;

            if ($selected) {
                $document->setAttribute($key, $resolved);
            }
        }

        if ($hasRelationshipSelections && $selectionsMap !== null) {
            foreach ($allAttributes as $attribute) {
                $key = $attribute->key;

                if ($attribute->relationship !== null || $key === Document::PERMISSIONS) {
                    continue;
                }

                if (! isset($selectionsMap[$key]) && isset($filteredValue[$key])) {
                    $document->setAttribute($key, $filteredValue[$key]);
                }
            }
        }

        $document->setUndecoded($undecoded);

        foreach (\array_keys($deferred) as $key) {
            // A filter may have removed one, and a selection leaves out the ones only decoded for a relationship.
            if (! $document->offsetExists($key)) {
                unset($deferred[$key]);
            } elseif ($document->getAttribute($key) !== $filteredValue[$key]) {
                // The filter of another attribute gave it a value, which is not stored anywhere.
                unset($deferred[$key]);
                $encrypted->preventCaching();
            }
        }
        $encrypted->keep($document, $collection->getId(), $deferred);

        return ['attributes' => $deferred, 'embedding' => $embedding];
    }

    /**
     * Whether one of the filters is the application's, so may return documents it read. One that replaces the
     * decode of a built-in filter is: only the built-in ones are declared in this file. A signature ends with the decode.
     *
     * @param  list<string>  $filters
     */
    private static function canReturnDocuments(array $filters): bool
    {
        foreach ($filters as $filter) {
            if (Filter::tryFrom($filter) === null || ! \str_contains(self::$filters[$filter]['signature'] ?? '', ':'.__FILE__.':')) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param  array<string>  $filters
     * @param  array<string, bool>  $disabled
     * @return list<string>
     */
    private static function activeFilters(array $filters, array $disabled): array
    {
        return \array_values(\array_filter($filters, static fn (string $filter): bool => ! isset($disabled[$filter])));
    }

    /**
     * Decode the values a document holds as stored, in place.
     *
     * @param  list<array{path: list<int|string>, attributes: array<string, array{filters: list<string>, array: bool}>}>  $places  Where they are
     * @param  string  $collection  The document's own
     *
     * @throws DatabaseException
     */
    private function decrypt(Document $document, array $places, string $collection): Document
    {
        if ($places !== []) {
            self::decryptedReads()->get()?->preventCaching();
        }

        /** @var \SplObjectStorage<Document, null> $done A document a filter embedded twice is decoded once. */
        $done = new \SplObjectStorage();
        foreach ($places as ['path' => $path, 'attributes' => $attributes]) {
            $this->decryptPath($document, $path, $attributes, $done, $path === [] ? $collection : null);
        }

        return $document;
    }

    /**
     * @param  Document|array<mixed>  $node
     * @param  list<int|string>  $path
     * @param  array<string, array{filters: list<string>, array: bool}>  $attributes
     * @param  \SplObjectStorage<Document, null>  $done
     * @param  string|null  $collection  Of the document at the path, null when the document says so
     * @return Document|array<mixed>
     *
     * @throws DatabaseException
     */
    private function decryptPath(Document|array $node, array $path, array $attributes, \SplObjectStorage $done, ?string $collection = null): Document|array
    {
        if ($path !== []) {
            $segment = \array_shift($path);
            $child = $node[$segment] ?? null;
            if ($child instanceof Document) {
                $this->decryptPath($child, $path, $attributes, $done);
            } elseif (\is_array($child)) {
                $node[$segment] = $this->decryptPath($child, $path, $attributes, $done);
            }

            return $node;
        }

        if ($node instanceof Document) {
            if ($done->offsetExists($node)) {
                return $node;
            }
            $done->offsetSet($node);
        }

        /** @var array<string, mixed> $row */
        $row = $node;
        $document = $node instanceof Document ? $node : new Document($row);
        $undecoded = $document->getUndecoded();
        foreach ($attributes as $key => ['filters' => $filters, 'array' => $array]) {
            $stored = $document->getAttribute($key);
            [$nodes, $failed] = $this->decodeNodes($filters, $array && \is_array($stored) ? $stored : [$stored], $document, $key, $collection ?? $document->getCollection());
            $value = $array ? $nodes : $nodes[0];
            if ($failed) {
                $undecoded[$key] = $stored;
            }
            $document->setAttribute($key, $value);
            $node[$key] = $value;
        }
        $document->setUndecoded($undecoded);

        return $node;
    }

    /**
     * Decode the values a document carries under each join alias as a direct read of the joined
     * collection would: cast to their types, then passed through every decode filter they declare,
     * with a document built from the joined row. An alias whose `$id` is null matched no row, and
     * its values stay null.
     *
     * @param  array<string, Document>  $collections  The collection each join alias reads
     *
     * @throws DatabaseException
     */
    protected function decodeJoins(Document $document, array $collections): Document
    {
        $outer = $this->deferredTo();
        if ($outer !== null) {
            // The document has these values under another name than they were read with, so they are decoded now.
            $outer->preventCaching();

            return $this->deferral()->with(null, fn (): Document => $this->decodeJoins($document, $collections));
        }

        foreach ($this->joinedRows($document, $collections) as $alias => $row) {
            $collection = $collections[$alias];
            $keys = \array_map(\strval(...), \array_keys($row));

            $joined = Document::fromRow(\array_replace($row, [Document::COLLECTION => $collection->getId()]));
            $joined = $this->castAfterDocument($collection, $joined);
            $joined = $this->casting($collection, $joined);
            $joined = $this->decode($collection, $joined, $keys);

            foreach ($keys as $key) {
                $document->setAttribute($alias.'.'.$key, $joined->getAttribute($key));
            }
        }

        return $document;
    }

    /**
     * Encode the values a document carries under each join alias back to how the joined collection
     * stores them. Returns a copy: the document is usually a caller's cursor, which keeps its
     * decoded values.
     *
     * @param  array<string, Document>  $collections  The collection each join alias reads
     *
     * @throws DatabaseException
     */
    protected function encodeJoins(Document $document, array $collections): Document
    {
        $rows = $this->joinedRows($document, $collections);
        if ($rows === []) {
            return $document;
        }

        $encoded = clone $document;
        foreach ($rows as $alias => $row) {
            $collection = $collections[$alias];
            $keys = \array_map(\strval(...), \array_keys($row));

            $joined = Document::fromRow(\array_replace($row, [Document::COLLECTION => $collection->getId()]));
            $joined = $this->encode($collection, $joined, applyDefaults: false);
            $joined = $this->castBefore($collection, $joined);

            foreach ($keys as $key) {
                $encoded->setAttribute($alias.'.'.$key, $joined->getAttribute($key));
            }
        }

        return $encoded;
    }

    /**
     * The row each join alias carries in a document, by attribute. `$permissions` is never encoded
     * or decoded, and an alias whose `$id` is null matched no row: both are left out.
     *
     * @param  array<string, Document>  $collections
     * @return array<string, array<string, mixed>>
     */
    private function joinedRows(Document $document, array $collections): array
    {
        if ($collections === []) {
            return [];
        }

        $rows = [];
        foreach ($document as $key => $value) {
            $key = (string) $key;
            $dot = \strpos($key, '.');
            if ($dot === false) {
                continue;
            }

            $alias = \substr($key, 0, $dot);
            $attribute = \substr($key, $dot + 1);
            if (! isset($collections[$alias]) || $attribute === Document::PERMISSIONS) {
                continue;
            }

            $rows[$alias][$attribute] = $value;
        }

        return \array_filter(
            $rows,
            static fn (array $row): bool => ! \array_key_exists(Document::ID, $row) || $row[Document::ID] !== null,
        );
    }

    /**
     * Cast document attribute values to their PHP types by the collection's attributes.
     *
     * @internal
     */
    public function casting(Document $collection, Document $document): Document
    {
        if ($this->adapter->hasFeature(Feature\Casting::class)) {
            return $document;
        }

        foreach (Collection::fromDocument($collection)->attributesWith($this->internalAttributes()) as $attribute) {
            $key = $attribute->key;
            $type = $attribute->type;
            $array = $attribute->array;

            $needsCast = $array || match ($type) {
                ColumnType::Id,
                ColumnType::Boolean,
                ColumnType::Integer,
                ColumnType::BigInteger,
                ColumnType::Float,
                ColumnType::Double => true,
                default => false,
            };
            if (! $needsCast || $key === Document::PERMISSIONS) {
                continue;
            }

            $value = $document->getAttribute($key);
            if (\is_null($value)) {
                continue;
            }

            if ($array) {
                $value = ! \is_string($value)
                    ? $value
                    : \json_decode($value, true);
            } else {
                $value = [$value];
            }

            /** @var array<int|string, scalar|null> $value */
            foreach ($value as $index => $node) {
                $value[$index] = match ($type) {
                    ColumnType::Id => (string) $node,
                    ColumnType::Boolean => (bool) $node,
                    ColumnType::Integer => (int) $node,
                    ColumnType::BigInteger => $this->castBigInteger($node, $attribute->signed),
                    ColumnType::Float,
                    ColumnType::Double => (float) $node,
                    default => $node,
                };
            }

            $document->setAttribute($key, ($array) ? $value : $value[0]);
        }

        return $document;
    }

    private function castBigInteger(mixed $value, bool $signed): mixed
    {
        if (\is_string($value) && BigInt::fitsPhpInt($value, $signed)) {
            return (int) $value;
        }

        return $value;
    }

    /**
     * Set a metadata value to be printed in the query comments
     */
    public function setMetadata(string $key, mixed $value): static
    {
        $this->adapter->setMetadata($key, $value);

        return $this;
    }

    /**
     * @return array<string, mixed>
     */
    public function getMetadata(): array
    {
        return $this->adapter->getMetadata();
    }

    public function resetMetadata(): void
    {
        $this->adapter->resetMetadata();
    }

    /**
     * Executes $callback with $timestamp set to $requestTimestamp.
     * Scoped to the calling coroutine and the coroutines it starts.
     *
     * @template T
     *
     * @param  callable(): T  $callback
     * @return T
     */
    public function withRequestTimestamp(?NativeDateTime $requestTimestamp, callable $callback): mixed
    {
        return $this->requestTimestamp()->with($requestTimestamp, $callback);
    }

    /**
     * The id of the adapter's connection, or null for an adapter without one.
     */
    public function getConnectionId(): ?string
    {
        if (! $this->adapterHasFeature(Feature\Connection::class)) {
            return null;
        }

        return $this->adapter->id();
    }

    /**
     * The host the adapter is connected to, or null for an adapter without a connection.
     */
    public function getHostname(): ?string
    {
        if (! $this->adapterHasFeature(Feature\Connection::class)) {
            return null;
        }

        return $this->adapter->hostname();
    }

    /**
     * Whether the adapter's connection answers. An adapter without a connection is always reachable.
     */
    public function ping(): bool
    {
        if (! $this->adapterHasFeature(Feature\Connection::class)) {
            return true;
        }

        return $this->adapter->ping();
    }

    /**
     * Re-establish the adapter's connection; nothing to do for an adapter without one.
     */
    public function reconnect(): void
    {
        if ($this->adapterHasFeature(Feature\Connection::class)) {
            $this->adapter->reconnect();
        }
    }

    /**
     * The attributes a collection may declare besides the internal ones; 0 when there is no limit.
     */
    public function getLimitForAttributes(): int
    {
        $limits = $this->adapter->limits();

        return $limits->attributes === 0 ? 0 : $limits->attributes - $limits->defaultAttributes;
    }

    /**
     * The indexes a collection may declare besides the internal ones.
     */
    public function getLimitForIndexes(): int
    {
        $limits = $this->adapter->limits();

        return $limits->indexes - $limits->defaultIndexes;
    }

    public function getMaxUidLength(): int
    {
        return $this->adapter->limits()->uidLength;
    }

    /**
     * Convert each filter to what its attribute stores. With the collections a query set's joins
     * read, a filter on `alias.attribute` is converted by that collection's attribute, and the
     * filters of each join's ON list and the conditions of each having() are converted too. A
     * having condition on the alias of a min or max is converted by the aggregated attribute, on
     * any other aggregate alias it is left as it is. Aggregates and selects are left as they are.
     *
     * @param  array<Query>  $queries
     * @param  array<string, Document>  $joinedCollections  The collection each join alias reads
     * @return array<Query>
     *
     * @throws QueryException
     * @throws \Utopia\Database\Exception
     */
    public function convertQueries(Document $collection, array $queries, array $joinedCollections = []): array
    {
        $attributesById = $this->buildAttributeMap($collection, $joinedCollections);
        $isNestedQueryAttributeSupported = $this->adapter->supports(Capability::Objects)
            && $this->adapter->supports(Capability::DefinedAttributes);

        $havingAttributesById = null;
        foreach ($queries as $index => $query) {
            $method = $query->getMethod();

            if ($method->isAggregate() || $method === Method::Select || $method === Method::Relationship) {
                continue;
            }

            if ($method->isJoin()) {
                /** @var array<Query> $onQueries */
                $onQueries = $query->getJoinOnQueries();
                $this->convertQueriesWithMap($onQueries, $attributesById, $isNestedQueryAttributeSupported);

                continue;
            }

            if ($method === Method::Having) {
                $havingAttributesById ??= $this->withAggregateAliases($attributesById, $queries);
                /** @var array<Query> $conditions */
                $conditions = $query->getValues();
                $query->setValues($this->convertQueriesWithMap($conditions, $havingAttributesById, $isNestedQueryAttributeSupported));

                continue;
            }

            $converted = $this->convertQueriesWithMap([$query], $attributesById, $isNestedQueryAttributeSupported);
            if ($converted === []) {
                unset($queries[$index]);
            } else {
                $queries[$index] = $converted[0];
            }
        }

        return \array_values($queries);
    }

    /**
     * The collection's attributes and the internal ones by key, and each joined collection's under
     * `alias.key`, built once per conversion rather than per query.
     *
     * @param  array<string, Document>  $joinedCollections
     * @return array<string, Attribute>
     */
    private function buildAttributeMap(Document $collection, array $joinedCollections = []): array
    {
        $internal = $this->internalAttributes();

        $attributesById = [];
        foreach ([...Collection::fromDocument($collection)->attributes(), ...$internal] as $attribute) {
            $attributesById[$attribute->key] = $attribute;
        }

        foreach ($joinedCollections as $alias => $joined) {
            foreach ([...Collection::fromDocument($joined)->attributes(), ...$internal] as $attribute) {
                $attributesById[$alias.'.'.$attribute->key] ??= $attribute;
            }
        }

        return $attributesById;
    }

    /**
     * The attribute map a having condition is converted by: an aggregate alias names the result of
     * its aggregate, which for min and max has the type of the aggregated attribute.
     *
     * @param  array<string, Attribute>  $attributesById
     * @param  array<Query>  $queries
     * @return array<string, Attribute>
     */
    private function withAggregateAliases(array $attributesById, array $queries): array
    {
        foreach ($queries as $query) {
            $method = $query->getMethod();
            $alias = $query->getAlias();
            if (! $method->isAggregate() || $alias === '') {
                continue;
            }

            $aggregated = \in_array($method, [Method::Min, Method::Max], true)
                ? $attributesById[$query->getAttribute()] ?? null
                : null;

            if ($aggregated === null) {
                unset($attributesById[$alias]);
            } else {
                $attributesById[$alias] = $aggregated;
            }
        }

        return $attributesById;
    }

    /**
     * @param array<Query> $queries
     * @param array<string, Attribute> $attributesById
     * @return array<Query>
     * @throws QueryException
     * @throws \Utopia\Database\Exception
     */
    private function convertQueriesWithMap(array $queries, array $attributesById, bool $isNestedQueryAttributeSupported): array
    {
        $converted = [];

        foreach ($queries as $query) {
            // A relationship query shapes related documents and matches no row, so it is dropped from the
            // conditions, along with a logical query it leaves empty. Only an unvalidated read gets here with one.
            if ($query->getMethod() === Method::Relationship) {
                continue;
            }

            if ($query->isNested()) {
                /** @var array<Query> $nestedQueries */
                $nestedQueries = $query->getValues();
                $values = $this->convertQueriesWithMap($nestedQueries, $attributesById, $isNestedQueryAttributeSupported);
                if ($values === [] && $nestedQueries !== []) {
                    continue;
                }
                $query->setValues($values);
            }

            $converted[] = $this->convertQueryWithMap($query, $attributesById, $isNestedQueryAttributeSupported);
        }

        return $converted;
    }

    /**
     * @throws QueryException
     * @throws \Utopia\Database\Exception
     */
    public function convertQuery(Document $collection, Query $query): Query
    {
        $attributesById = $this->buildAttributeMap($collection);
        $isNestedQueryAttributeSupported = $this->adapter->supports(Capability::Objects)
            && $this->adapter->supports(Capability::DefinedAttributes);

        return $this->convertQueryWithMap($query, $attributesById, $isNestedQueryAttributeSupported);
    }

    /**
     * @param array<string, Attribute> $attributesById
     * @throws QueryException
     * @throws \Utopia\Database\Exception
     */
    private function convertQueryWithMap(Query $query, array $attributesById, bool $isNestedQueryAttributeSupported): Query
    {
        $queryAttribute = $query->getAttribute();
        $isNestedQueryAttribute = $isNestedQueryAttributeSupported && \str_contains($queryAttribute, '.');

        $attribute = $attributesById[$queryAttribute] ?? null;

        if ($attribute === null && $isNestedQueryAttribute) {
            $baseAttribute = \explode('.', $queryAttribute, 2)[0];
            $base = $attributesById[$baseAttribute] ?? null;
            if ($base !== null && $base->type === ColumnType::Object) {
                $query->setAttributeType(ColumnType::Object->value);
            }
        }

        if ($attribute !== null) {
            $query->setOnArray($attribute->array);
            $query->setAttributeType($attribute->type->value);

            if ($attribute->type === ColumnType::Datetime) {
                $values = $query->getValues();
                foreach ($values as $valueIndex => $value) {
                    try {
                        /** @var string $value */
                        $values[$valueIndex] = $this->adapterHasFeature(Feature\Casting::class)
                            ? $this->adapter->castDatetime($value)
                            : DateTime::setTimezone($value);
                    } catch (Throwable $e) {
                        throw new QueryException($e->getMessage(), $e->getCode(), $e);
                    }
                }
                $query->setValues($values);
            }
        } elseif (! $this->adapter->supports(Capability::DefinedAttributes)) {
            $values = $query->getValues();
            // setting attribute type to properly apply filters in the adapter level
            if ($this->adapter->supports(Capability::Objects) && $this->isCompatibleObjectValue($values)) {
                $query->setAttributeType(ColumnType::Object->value);
            }
        }

        return $query;
    }

    /**
     * The definition of the metadata collection, which stores every other collection's definition.
     */
    public static function collectionDefinition(): Collection
    {
        return clone self::sharedDefinition();
    }

    /**
     * The one instance collectionDefinition() copies; whoever is handed it must not let it reach code that may
     * change it.
     */
    private static function sharedDefinition(): Collection
    {
        if (self::$definition !== null) {
            return self::$definition;
        }

        $definition = Collection::create(
            id: self::METADATA,
            name: 'collections',
            attributes: [
                Attribute::string(self::COLLECTION_NAME, 256, required: true),
                Attribute::string(self::COLLECTION_ATTRIBUTES, 1_000_000, filters: [Filter::Json]),
                Attribute::string(self::COLLECTION_INDEXES, 1_000_000, filters: [Filter::Json]),
                Attribute::boolean(self::COLLECTION_DOCUMENT_SECURITY, required: true),
            ],
            documentSecurity: false,
            metadata: [Document::COLLECTION => self::METADATA],
        );
        $definition->attributes();
        $definition->indexes();

        return self::$definition = $definition;
    }

    /**
     * The attributes every document carries; `$tenant` only under shared tables.
     *
     * @return list<Attribute>
     */
    public function internalAttributes(): array
    {
        return self::internalAttributesFor($this->adapter->hasSharedTables());
    }

    /**
     * @internal for library code without a Database instance; use internalAttributes()
     *
     * @return list<Attribute>
     */
    public static function internalAttributesFor(bool $sharedTables): array
    {
        return self::$internalAttributes[(int) $sharedTables] ??= [
            Attribute::string(Document::ID, required: true),
            Attribute::id(Document::SEQUENCE, required: true),
            Attribute::string(Document::COLLECTION, required: true),
            ...($sharedTables ? [Attribute::id(Document::TENANT)] : []),
            Attribute::datetime(Document::CREATED_AT),
            Attribute::datetime(Document::UPDATED_AT),
            Attribute::string(Document::PERMISSIONS, 1_000_000, default: [], filters: [Filter::Json]),
        ];
    }

    /**
     * The columns the engine holds for a collection, read back from its catalog; empty where the adapter does not
     * support Capability::SchemaIntrospection.
     *
     * @return list<Schema\Column>
     *
     * @throws DatabaseException
     */
    public function getSchemaAttributes(string $collection): array
    {
        if (! $this->adapter->supports(Capability::SchemaIntrospection)) {
            return [];
        }

        return $this->adapter->getSchemaAttributes($collection);
    }

    /**
     * The indexes the engine holds for a collection, read back from its catalog; empty where the adapter does not
     * support Capability::SchemaIntrospection.
     *
     * @return list<Schema\Index>
     *
     * @throws DatabaseException
     */
    public function getSchemaIndexes(string $collection): array
    {
        if (! $this->adapter->supports(Capability::SchemaIntrospection)) {
            return [];
        }

        return $this->adapter->getSchemaIndexes($collection);
    }

    /**
     * @return array{0: string, 1: string}
     */
    public function getCacheBaseKeys(string $collectionId, ?string $documentId = null): array
    {
        $hostname = $this->getHostname();

        $tenantSegment = $this->adapter->getTenant();

        if (
            $collectionId === self::METADATA &&
            $this->adapter->hasSharedTables() &&
            $documentId !== null &&
            isset($this->globalCollections[$documentId])
        ) {
            $tenantSegment = null;
        }

        $collectionKey = \sprintf(
            '%s-cache-%s:%s:%s:%s:collection:%s',
            $this->cacheName,
            $hostname ?? '',
            $this->adapter->getDatabase(),
            $this->getNamespace(),
            $tenantSegment,
            $collectionId
        );

        return [$collectionKey, $documentId ? "{$collectionKey}:{$documentId}" : ''];
    }

    /**
     * @param  array<string>  $selects
     * @return array{0: string, 1: string, 2: string}
     */
    public function getCacheKeys(string $collectionId, ?string $documentId = null, array $selects = []): array
    {
        [$collectionKey, $documentKey] = $this->getCacheBaseKeys($collectionId, $documentId);

        if ($documentId) {
            $sortedSelects = $selects;
            \sort($sortedSelects);

            $relationships = $collectionId !== self::METADATA && ($this->relationshipHook?->isEnabled() ?? false);
            $filters = $this->getActiveFilterSignatures();
            $memoKey = ($filters === [] ? '-' : '+')
                .($relationships ? '1' : '0')
                .($sortedSelects === [] ? '' : (\json_encode($sortedSelects) ?: "\0"));

            $hash = self::$documentKeyHashes[$memoKey] ?? null;
            if ($hash === null) {
                $payload = \json_encode([
                    'selects' => $sortedSelects,
                    'relationships' => $relationships,
                    'filters' => $filters,
                ]) ?: '';
                $hash = \md5($payload);

                if (\count(self::$documentKeyHashes) >= self::DOCUMENT_KEY_HASHES_LIMIT) {
                    self::$documentKeyHashes = [];
                }
                self::$documentKeyHashes[$memoKey] = $hash;
            }
            $documentHashKey = $documentKey . ':' . $hash;
        }

        return [
            $collectionKey,
            $documentKey,
            $documentHashKey ?? '',
        ];
    }

    /**
     * Key of a collection's caller-owned withCache() region. find() caches its results in
     * the query cache instead; purgeCachedQueries() clears both.
     */
    public function getQueryCacheKey(string $collectionId, ?string $namespace = null): string
    {
        return \sprintf(
            '%s-cache-%s:%s:%s:%s:collection:%s:query',
            $this->cacheName,
            $this->getHostname() ?? '',
            $this->adapter->getDatabase(),
            $namespace ?? $this->getNamespace(),
            $this->adapter->getTenant(),
            $collectionId,
        );
    }

    protected function getQueryCacheScope(?string $namespace = null): Scope
    {
        return new Scope(
            hostname: $this->getHostname() ?? '',
            database: $this->adapter->getDatabase(),
            namespace: $namespace ?? $this->adapter->getNamespace(),
            tenant: $this->adapter->getTenant(),
            name: $this->cacheName,
            writerTimeout: $this->cacheWriterTimeout,
        );
    }

    /**
     * Stable cache field for cached query entries on a collection.
     *
     * @internal
     *
     * @param  array<Query>  $queries
     */
    public function getQueryCacheField(
        ?Document $collection = null,
        array $queries = [],
        string $field = 'documents',
        PermissionType $forPermission = PermissionType::Read,
    ): ?string {
        $this->checkQueryTypes($queries);

        if ($forPermission !== PermissionType::Read || $this->adapter->inTransaction()) {
            return null;
        }

        foreach ($queries as $query) {
            if ($query->getMethod() === Method::OrderRandom) {
                return null;
            }
        }

        $authorizationRoles = \array_values(\array_unique($this->authorization->getRoles()));
        \sort($authorizationRoles);

        $queryPayload = [
            'version' => 1,
            'authorization' => [
                'enabled' => $this->authorization->getStatus(),
                'roles' => $authorizationRoles,
            ],
            'database' => $this->getDatabase(),
            'queries' => \array_map(
                fn (Query $query): array => $this->serializeQueryCacheQuery($query),
                $queries,
            ),
            'relationships' => $this->relationshipHook?->isEnabled() ?? false,
            'filters' => $this->getActiveFilterSignatures(),
        ];

        return \sprintf(
            '%s:%s:%s',
            $collection === null ? '' : Collection::fromDocument($collection)->fingerprint(),
            \md5(\json_encode($queryPayload) ?: ''),
            $field,
        );
    }

    /**
     * @return array<string, mixed>
     */
    private function serializeQueryCacheQuery(Query $query): array
    {
        $serialized = [
            'method' => $query->getMethod()->value,
        ];

        if ($query->getAttribute() !== '') {
            $serialized['attribute'] = $query->getAttribute();
        }

        $values = [];
        foreach ($query->getValues() as $value) {
            if ($value instanceof Query) {
                $values[] = $this->serializeQueryCacheQuery($value);
                continue;
            }

            $values[] = $this->normalizeQueryCacheQueryValue($value);
        }

        $serialized['values'] = $values;

        return $serialized;
    }

    private function normalizeQueryCacheQueryValue(mixed $value): mixed
    {
        if ($value instanceof Document) {
            $value = $value->getArrayCopy();
        }

        if (! \is_array($value)) {
            return $value;
        }

        foreach ($value as $key => $item) {
            $value[$key] = $this->normalizeQueryCacheQueryValue($item);
        }

        return $value;
    }

    protected function getCollectionMetadataCacheKey(string $collection): string
    {
        $tenant = $this->adapter->getTenant();
        $tenantKey = match (true) {
            $tenant === null => 'null',
            \is_int($tenant) => 'integer:'.$tenant,
            default => 'string:'.\strlen($tenant).':'.$tenant,
        };

        return $this->adapter->getDatabase().'::'.$this->adapter->getNamespace()
            .'::'.$tenantKey.'::'.$collection;
    }

    /**
     * The filter signatures last built and the inputs they were built from, kept because cache keys need them on
     * every read. An input that has not changed is the same array, which compares in constant time.
     *
     * @var array{filters: array<string, mixed>, codecs: array<string, string>, exclusions: array<string, bool>, signatures: array<string, string>}|null
     */
    private static ?array $filterSignatures = null;

    /**
     * Document cache key hashes under the filter signatures last built, by whether filters apply, the relationships
     * flag and the sorted selects.
     *
     * @var array<string, string>
     */
    private static array $documentKeyHashes = [];

    private const int DOCUMENT_KEY_HASHES_LIMIT = 1024;

    /**
     * @return array<string, string>
     */
    private function getActiveFilterSignatures(): array
    {
        if (! $this->filtering()->get()) {
            return [];
        }

        $codecs = $this->codecs?->signatures() ?? [];
        $exclusions = $this->filterExclusions()->get() ?? [];

        $built = self::$filterSignatures;
        if (
            $built !== null
            && $built['filters'] === self::$filters
            && $built['codecs'] === $codecs
            && $built['exclusions'] === $exclusions
        ) {
            return $built['signatures'];
        }

        $signatures = [];

        foreach (self::$filters as $name => $callbacks) {
            $signatures[$name] = $callbacks['signature'];
        }

        $signatures = \array_diff_key($codecs + $signatures, $exclusions);
        \ksort($signatures);

        if ($built === null || $built['signatures'] !== $signatures) {
            self::$documentKeyHashes = [];
        }
        self::$filterSignatures = [
            'filters' => self::$filters,
            'codecs' => $codecs,
            'exclusions' => $exclusions,
            'signatures' => $signatures,
        ];

        return $signatures;
    }

    /**
     * Run mandatory cache invalidation for a lifecycle event.
     */
    protected function invalidate(Event $event, mixed $data = null): void
    {
        $invalidator = $this->invalidator;
        if ($invalidator === null || ! $invalidator->isMutation($event)) {
            return;
        }

        $tokens = $this->getInvalidationTokens($event, $data);
        $invalidator->block($tokens);
        $invalidator->activate($tokens, $this->cacheWriterTimeout);
    }

    /**
     * @return array<string, string>
     */
    protected function getInvalidationTokens(Event $event, mixed $data = null): array
    {
        return $this->invalidator?->tokens(
            $event,
            $data,
            $this->getQueryCacheScope(),
            $this->adapter->hasSharedTables() && $this->adapter->isTenantPerDocument(),
        ) ?? [];
    }

    /**
     * @param  array<string, string>  $tokens
     */
    protected function blockInvalidation(array $tokens): void
    {
        $this->invalidator?->block($tokens);
    }

    /**
     * @param  array<string, string>  $tokens
     */
    protected function activateInvalidation(array $tokens): void
    {
        $this->invalidator?->activate($tokens, $this->cacheWriterTimeout);
    }

    /**
     * The registered lifecycle hooks that handle the event now; a trigger site builds the typed event only when there
     * is one, and hands them to {@see self::dispatch()}.
     *
     * An operation computes the list once and reuses it for every event of its dispatch loop, so the list is a
     * snapshot: a hook silenced while the loop runs still receives the rest of that operation's events, one
     * unsilenced stays out of them, and the change applies from the next operation.
     *
     * @return list<Lifecycle>
     */
    protected function listens(Event $event): array
    {
        if ($this->lifecycleHooks === [] || $this->areEventsSilenced()) {
            return [];
        }

        $silenced = $this->silencedListeners()->get();
        $active = [];
        foreach ($this->lifecycleHooks as $hook) {
            if ($hook instanceof Named && isset($silenced[$hook->getName()])) {
                continue;
            }
            if ($hook instanceof Selective && ! $hook->handles($event)) {
                continue;
            }
            $active[] = $hook;
        }

        return $active;
    }

    /**
     * Hand a typed event to the lifecycle hooks {@see self::listens()} returned for it, after mandatory invalidation
     * succeeded.
     *
     * Whether a hook's exception reaches the caller depends on the event
     * ({@see propagatesHookFailures()}); an \Error always does.
     *
     * @param  list<Lifecycle>  $listeners
     */
    protected function dispatch(Domain $event, array $listeners): void
    {
        $propagates = $this->propagatesHookFailures($event->event);

        foreach ($listeners as $hook) {
            try {
                $hook->handle($event);
            } catch (Exception $exception) {
                if ($propagates) {
                    throw $exception;
                }
            }
        }
    }

    /**
     * Hand a typed event to the lifecycle hooks that handle it and let the first hook exception reach the caller
     * whatever the event's default. Document writes and purgeCachedDocument() dispatch Event::DocumentPurge through
     * it; the schema changes that purge a collection dispatch it through dispatch(), isolated.
     *
     * @param  list<Lifecycle>  $listeners
     */
    protected function dispatchPropagating(Domain $event, array $listeners): void
    {
        foreach ($listeners as $hook) {
            $hook->handle($event);
        }
    }

    /**
     * Keeps 7.x behaviour: the events it dispatched unguarded let a listener failure fail
     * the call; the ones it wrapped in try/catch isolate every hook from the others.
     */
    private function propagatesHookFailures(Event $event): bool
    {
        return match ($event) {
            Event::IndexCreate,
            Event::IndexesCreate,
            Event::DocumentRead,
            Event::DocumentCreate,
            Event::DocumentsCreate,
            Event::DocumentUpdate,
            Event::DocumentsUpdate,
            Event::DocumentUpsert,
            Event::DocumentsUpsert,
            Event::DocumentIncrease,
            Event::DocumentDecrease,
            Event::DocumentDelete,
            Event::DocumentsDelete,
            Event::DocumentFind,
            Event::DocumentAggregate,
            Event::DocumentCount,
            Event::DocumentSum => true,
            Event::All,
            Event::DatabaseList,
            Event::DatabaseCreate,
            Event::DatabaseUpdate,
            Event::DatabaseDelete,
            Event::CollectionList,
            Event::CollectionCreate,
            Event::CollectionUpdate,
            Event::CollectionRead,
            Event::CollectionDelete,
            Event::DocumentPurge,
            Event::PermissionsCreate,
            Event::PermissionsRead,
            Event::PermissionsDelete,
            Event::AttributeCreate,
            Event::AttributesCreate,
            Event::AttributeUpdate,
            Event::AttributeRename,
            Event::AttributeDelete,
            Event::IndexRename,
            Event::IndexDelete => false,
        };
    }

    /**
     * Create a document instance of the appropriate type from data read back from storage or the
     * cache. Non-string permissions are dropped, as Document::fromStorage() does, instead of failing
     * the read; a mapped type is kept.
     *
     * @param  array<string, mixed>  $data  Document data
     */
    protected function newDocument(string $collection, array $data): Document
    {
        $className = $this->documentTypes[$collection] ?? null;
        if ($className === null) {
            return Document::fromStorage($data);
        }

        try {
            return $className::fromArray($data);
        } catch (StructureException) {
            return $className::fromArray(self::withStringPermissions($data));
        }
    }

    /**
     * The data with the non-string permissions of the document, and of the documents nested in it
     * the way the Document constructor nests them, dropped.
     *
     * @param  array<string, mixed>  $data
     * @return array<string, mixed>
     */
    private static function withStringPermissions(array $data): array
    {
        $permissions = $data[Document::PERMISSIONS] ?? null;
        if (\is_array($permissions)) {
            $data[Document::PERMISSIONS] = \array_values(\array_filter($permissions, \is_string(...)));
        }

        foreach ($data as $key => $value) {
            if (! \is_array($value)) {
                continue;
            }

            if (isset($value[Document::ID]) || isset($value[Document::COLLECTION])) {
                /** @var array<string, mixed> $value */
                $data[$key] = self::withStringPermissions($value);

                continue;
            }

            foreach ($value as $childKey => $child) {
                if (\is_array($child) && (isset($child[Document::ID]) || isset($child[Document::COLLECTION]))) {
                    /** @var array<string, mixed> $child */
                    $value[$childKey] = self::withStringPermissions($child);
                }
            }
            $data[$key] = $value;
        }

        return $data;
    }

    /**
     * Run filter $name's encode on one value of $attribute in $collection.
     *
     * A filter registered with addFilter() is called as fn ($value, $document, $database, $attribute, $collection),
     * the same arguments decode gets. A user-defined callback declaring fewer parameters ignores the rest.
     *
     * @param  string  $attribute  Key of the attribute the value belongs to
     * @param  string  $collection  Id of the collection the attribute belongs to
     *
     * @throws DatabaseException
     */
    protected function encodeAttribute(string $name, mixed $value, Document $document, string $attribute = '', string $collection = ''): mixed
    {
        try {
            $codec = $this->codecs?->get($name);
            if ($codec !== null) {
                return $codec->encode($value);
            }

            if (\array_key_exists($name, self::$filters)) {
                return self::$filters[$name]['encode']($value, $document, $this, $attribute, $collection);
            }
        } catch (Throwable $th) {
            throw new DatabaseException($th->getMessage(), $th->getCode(), $th);
        }

        throw new NotFoundException("Filter: {$name} not found");
    }

    /**
     * Run filter $filter's decode on one stored value of $attribute in $collection.
     *
     * A filter registered with addFilter() is called as fn ($value, $document, $database, $attribute, $collection).
     *
     * @param  string  $collection  Id of the collection the attribute belongs to
     *
     * @throws NotFoundException
     */
    protected function decodeAttribute(string $filter, mixed $value, Document $document, string $attribute, string $collection = ''): mixed
    {
        $codec = $this->codecs?->get($filter);
        if ($codec !== null) {
            return $codec->decode($value);
        }

        if (\array_key_exists($filter, self::$filters)) {
            return self::$filters[$filter]['decode']($value, $document, $this, $attribute, $collection);
        }

        throw new NotFoundException("Filter \"{$filter}\" not found for attribute \"{$attribute}\"");
    }

    private function isFilter(string $name): bool
    {
        return $this->codecs?->has($name) || \array_key_exists($name, self::$filters);
    }

    /**
     * The nodes of an attribute's value decoded by the filters, and whether a filter could not decode one of them.
     *
     * @param  array<string>  $filters
     * @param  array<int|string, mixed>  $nodes
     * @return array{array<int|string, mixed>, bool}
     */
    private function decodeNodes(array $filters, array $nodes, Document $document, string $attribute, string $collection): array
    {
        $filters = \array_reverse($filters);
        $failed = false;

        foreach ($nodes as $index => $node) {
            foreach ($filters as $filter) {
                $encoded = $node;
                $decode = fn (): mixed => $this->decodeAttribute($filter, $node, $document, $attribute, $collection);
                // The decode of `encrypt` may write, also when a filter made the read.
                $node = $filter === \Utopia\Database\Cache\Encrypted::FILTER && self::decoding()->get()
                    ? self::decoding()->with(false, $decode)
                    : $decode();
                $failed = $failed || ($node === false && $encoded !== false && $encoded !== null);
            }
            $nodes[$index] = $node;
        }

        return [$nodes, $failed];
    }

    /**
     * Check if values are compatible with object attribute type (hashmap/multi-dimensional array)
     *
     * @param  array<mixed>  $values
     */
    private function isCompatibleObjectValue(array $values): bool
    {
        if (empty($values)) {
            return false;
        }

        foreach ($values as $value) {
            if (! \is_array($value)) {
                return false;
            }

            if (empty($value)) {
                continue;
            }

            // simple indexed array => not an object
            if (\array_keys($value) === \range(0, \count($value) - 1)) {
                return false;
            }

            foreach ($value as $nestedValue) {
                if (\is_array($nestedValue)) {
                    continue;
                }
            }
        }

        return true;
    }

    /**
     * Retry a callable with exponential backoff
     *
     * @throws Throwable The last exception if all retries fail
     */
    private function withRetries(
        callable $operation,
        int $maxAttempts = 3,
        int $initialDelayMs = 100,
        float $multiplier = 2.0
    ): void {
        $attempt = 0;
        $delayMs = $initialDelayMs;
        $lastException = new DatabaseException('All retry attempts failed');

        while ($attempt < $maxAttempts) {
            try {
                $operation();

                return;
            } catch (Throwable $e) {
                if (! $this->isRetryable($e)) {
                    throw $e;
                }

                $lastException = $e;
                $attempt++;

                if ($attempt >= $maxAttempts) {
                    break;
                }

                if (\extension_loaded('swoole') && Coroutine::getCid() > 0) {
                    Coroutine::sleep($delayMs / 1000);
                } else {
                    \usleep($delayMs * 1000);
                }

                $delayMs = (int) ($delayMs * $multiplier);
            }
        }

        throw $lastException;
    }

    private function isRetryable(Throwable $error): bool
    {
        if ($this->mayHaveCommitted($error) || $this->retriedByTransaction($error)) {
            return false;
        }

        foreach (self::DETERMINISTIC_FAILURES as $deterministic) {
            if ($error instanceof $deterministic) {
                return false;
            }
        }

        return true;
    }

    /**
     * Generic cleanup operation with retry logic
     *
     * @param  string  $resourceType  Type of resource being cleaned up (e.g., 'attribute', 'index')
     *
     * @throws DatabaseException If cleanup fails after all retries
     */
    private function cleanup(
        callable $operation,
        string $resourceType,
        string $resourceId,
        int $maxAttempts = 3
    ): void {
        try {
            $this->withRetries($operation, maxAttempts: $maxAttempts);
        } catch (Throwable $e) {
            Console::error("Failed to cleanup {$resourceType} '{$resourceId}' after {$maxAttempts} attempts: ".$e->getMessage());
            throw $e;
        }
    }

    /**
     * Persist metadata with automatic rollback on failure
     *
     * A failure raised after the metadata write committed (its events), or a commit that
     * could not be confirmed, is rethrown unchanged and rolls nothing back: the definition it reports on may be stored.
     *
     * @param  callable|null  $rollbackOperation  Cleanup operation to run if persistence fails (null if no cleanup needed)
     * @param  bool  $shouldRollback  Whether rollback should be attempted (e.g., false for duplicates in shared tables)
     * @param  string  $operationDescription  Description of the operation for error messages
     * @param  bool  $rollbackReturnsErrors  Whether rollback operation returns error array (true) or throws (false)
     * @param  bool  $silentRollback  Whether a failed rollback is reported after the persistence error (true) or fails the call as a cleanup failure (false)
     *
     * @throws DatabaseException If metadata persistence fails after all retries
     */
    private function updateMetadata(
        Document $collection,
        ?callable $rollbackOperation,
        bool $shouldRollback,
        string $operationDescription = 'operation',
        bool $rollbackReturnsErrors = false,
        bool $silentRollback = false
    ): void {
        try {
            if ($collection->getId() !== self::METADATA) {
                $this->withRetries(
                    fn () => $this->silent(fn () => $this->updateDocument(self::METADATA, $collection->getId(), $collection))
                );
            }
        } catch (Throwable $e) {
            if ($this->mayHaveCommitted($e)) {
                throw $e;
            }

            $cleanupFailure = '';
            if ($shouldRollback && $rollbackOperation !== null) {
                if ($rollbackReturnsErrors) {
                    /** @var array<string> $cleanupErrors */
                    $cleanupErrors = $rollbackOperation();
                    if (! empty($cleanupErrors)) {
                        throw new DatabaseException(
                            "Failed to persist metadata after retries and cleanup encountered errors for {$operationDescription}: ".$e->getMessage().' | Cleanup errors: '.implode(', ', $cleanupErrors),
                            previous: $e
                        );
                    }
                } elseif ($silentRollback) {
                    try {
                        $rollbackOperation();
                    } catch (Throwable $cleanupError) {
                        $cleanupFailure = ' | Cleanup error: '.$cleanupError->getMessage();
                    }
                } else {
                    try {
                        $rollbackOperation();
                    } catch (Throwable $cleanupError) {
                        throw new DatabaseException(
                            "Failed to persist metadata after retries and cleanup failed for {$operationDescription}: ".$e->getMessage().' | Cleanup error: '.$cleanupError->getMessage(),
                            previous: $e
                        );
                    }
                }
            }

            throw new DatabaseException(
                "Failed to persist metadata after retries for {$operationDescription}: ".$e->getMessage().$cleanupFailure,
                previous: $e
            );
        }
    }
}
