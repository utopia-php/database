<?php

declare(strict_types=1);

namespace Utopia\Database\Adapter;

use Closure;
use Redis as RedisClient;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Redis\Swap;
use Utopia\Database\Adapter\Redis\Write;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Change;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\DateTime;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Contention as ContentionException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Operator as OperatorException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Transaction as TransactionException;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Id;
use Utopia\Database\Index;
use Utopia\Database\Operator;
use Utopia\Database\OperatorType;
use Utopia\Database\PermissionType;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Validator\BigInt;
use Utopia\Query\CursorDirection;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;

/**
 * Redis-backed adapter mirroring the Memory adapter's surface.
 *
 * Storage key schema (every key is prefixed with `KEY_PREFIX:`):
 *
 *     {ns}:dbs                                | SET  | database names
 *     {ns}:{db}:cols                          | SET  | collection IDs
 *     {ns}:{db}:meta:{col}                    | HASH | schema/attrs/indexes
 *     {ns}:{db}:doc:{col}:{id}                | STRING | JSON Document
 *     {ns}:{db}:idx:{col}                     | SET  | doc IDs in collection
 *     {ns}:{db}:perm:{col}:{letter}:{role}    | SET  | doc IDs by action+role
 *     {ns}:{db}:perm:doc:{col}:{id}           | HASH | role -> csv letters
 *     {ns}:{db}:grants:{col}                  | SET  | perm keys written for the collection
 *
 * Shared-tables variants bucket on tenant under `t:{tenant}` segments.
 */
class Redis extends Adapter implements
    Feature\Relationships,
    Feature\Upserts,
    Feature\Connection
{
    public const string KEY_PREFIX = 'utopia';

    public const string SEP = ':';

    private const int SCAN_BATCH_SIZE = 500;

    private const int JSON_DECODE_DEPTH = 512;

    private const string COMPARE_AND_SET = <<<'LUA'
        for index, key in ipairs(KEYS) do
            local stored = redis.call('GET', key)
            if stored == false then
                stored = ''
            end
            if stored ~= ARGV[index * 2 - 1] then
                return index
            end
        end
        for index, key in ipairs(KEYS) do
            local replacement = ARGV[index * 2]
            if replacement ~= '' then
                local reply = redis.pcall('SET', key, replacement)
                if type(reply) == 'table' and reply.err then
                    for written = index - 1, 1, -1 do
                        if ARGV[written * 2] ~= '' then
                            local expected = ARGV[written * 2 - 1]
                            if expected == '' then
                                redis.call('DEL', KEYS[written])
                            else
                                redis.call('SET', KEYS[written], expected)
                            end
                        end
                    end
                    return redis.error_reply(reply.err)
                end
            end
        end
        for index, key in ipairs(KEYS) do
            if ARGV[index * 2] == '' then
                redis.call('DEL', key)
            end
        end
        return 0
        LUA;

    private RedisClient $client;

    /**
     * @var array<int, array<int, array{op: string, payload: array<string, mixed>}>>
     */
    private array $journalStack = [];

    /**
     * The payload of each document read for update in the open transaction, by its key, kept current with the
     * transaction's own writes. Redis holds no row locks, so a write that relies on one compares the stored payload
     * with this read instead.
     *
     * @var array<string, string>
     */
    private array $locked = [];

    public function __construct(RedisClient $client)
    {
        $this->client = $client;
    }

    #[\Override]
    public function getDriver(): RedisClient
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
            Capability::Schemas,
            Capability::IndexFulltext,
            Capability::AttributeResizing,
            Capability::Objects,
            Capability::Operators,
            Capability::OrderRandom,
            Capability::DefinedAttributes,
            Capability::TransactionNested,
        ]);
    }

    #[\Override]
    public function ping(): bool
    {
        return (bool) $this->client->ping();
    }

    #[\Override]
    public function reconnect(): void
    {
    }

    #[\Override]
    public function hostname(): string
    {
        return $this->hostname;
    }

    #[\Override]
    public function startTransaction(): bool
    {
        $this->journalStack[] = [];
        $this->inTransaction++;

        return true;
    }

    #[\Override]
    public function commitTransaction(): bool
    {
        if ($this->inTransaction === 0) {
            return false;
        }

        $frame = \array_pop($this->journalStack);
        if ($frame !== null && $frame !== [] && $this->journalStack !== []) {
            $outerIndex = \count($this->journalStack) - 1;
            \array_push($this->journalStack[$outerIndex], ...$frame);
        }
        $this->inTransaction--;
        $this->releaseLocks();

        return true;
    }

    private function releaseLocks(): void
    {
        if ($this->inTransaction === 0) {
            $this->locked = [];
        }
    }

    #[\Override]
    public function rollbackTransaction(): bool
    {
        if ($this->inTransaction === 0) {
            return false;
        }

        try {
            $this->rollbackJournal();
            $this->inTransaction--;
            $this->releaseLocks();
        } catch (\Throwable $error) {
            $this->inTransaction = 0;
            $this->journalStack = [];
            $this->releaseLocks();

            throw $error;
        }

        return true;
    }

    #[\Override]
    public function create(string $name): bool
    {
        $name = $this->filter($name);
        $dbsKey = $this->key($this->nsBase(), 'dbs');

        $this->transaction(fn (RedisClient $client) => $client->sAdd($dbsKey, $name));

        return true;
    }

    /**
     * Renames every key of the database within the current namespace. A permission grant set records the
     * keys it guards, so its members are moved to the new key space too. A failure part way moves the keys
     * already moved back, newest first, and is thrown. Shared tables refuse the rename: other tenants'
     * keys share the database.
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
        $namespace = $this->getNamespace();
        $dbsKey = $this->key($this->nsBase(), 'dbs');

        if ((bool) $this->client->sIsMember($dbsKey, $name) === false) {
            throw new NotFoundException('Database not found');
        }

        if ((bool) $this->client->sIsMember($dbsKey, $new)) {
            throw new DuplicateException('Database already exists');
        }

        $from = $this->nsFor($namespace, $name).self::SEP;
        $to = $this->nsFor($namespace, $new).self::SEP;
        $grants = 'grants'.self::SEP;

        $this->transaction(function (RedisClient $client) use ($dbsKey, $name, $new, $from, $to, $grants): void {
            $moved = [];
            try {
                foreach ($this->scanKeys($client, $from.'*') as $key) {
                    if (! \str_starts_with($key, $from)) {
                        continue;
                    }

                    $target = $to.\substr($key, \strlen($from));
                    $this->renameKey($client, $key, $target);
                    $moved[$key] = $target;

                    if (\str_starts_with($target, $to.$grants)) {
                        $this->moveGrantMembers($client, $target, $from, $to);
                    }
                }

                $client->sRem($dbsKey, $name);
                $client->sAdd($dbsKey, $new);
            } catch (\Throwable $error) {
                foreach (\array_reverse($moved, true) as $key => $target) {
                    if (\str_starts_with($target, $to.$grants)) {
                        $this->moveGrantMembers($client, $target, $to, $from);
                    }
                    $this->renameKey($client, $target, $key);
                }
                $client->sRem($dbsKey, $new);
                $client->sAdd($dbsKey, $name);

                throw $error;
            }
        });

        return true;
    }

    /**
     * @throws DatabaseException When the key is gone
     */
    private function renameKey(RedisClient $client, string $key, string $target): void
    {
        if ($client->rename($key, $target) === false) {
            throw new DatabaseException('Failed to move '.$key.' to '.$target);
        }
    }

    /**
     * @return list<string>
     */
    private function scanKeys(RedisClient $client, string $pattern): array
    {
        $keys = [];
        $cursor = null;
        do {
            /** @var array<int, string>|false $batch */
            $batch = $client->scan($cursor, $pattern, self::SCAN_BATCH_SIZE);
            foreach (\is_array($batch) ? $batch : [] as $key) {
                $keys[$key] = true;
            }
        } while ($cursor !== 0 && $cursor !== null);

        return \array_map(\strval(...), \array_keys($keys));
    }

    private function moveGrantMembers(RedisClient $client, string $grantsKey, string $from, string $to): void
    {
        /** @var array<int, string>|false $members */
        $members = $client->sMembers($grantsKey);
        if (! \is_array($members) || $members === []) {
            return;
        }

        $moved = \array_map(
            static fn (string $member): string => \str_starts_with($member, $from) ? $to.\substr($member, \strlen($from)) : $member,
            $members,
        );

        $client->del($grantsKey);
        $client->sAdd($grantsKey, ...$moved);
    }

    #[\Override]
    public function exists(string $database): bool
    {
        return (bool) $this->client->sIsMember($this->key($this->nsBase(), 'dbs'), $this->filter($database));
    }

    #[\Override]
    public function collectionExists(string $database, string $collection): bool
    {
        if (! $this->exists($database)) {
            return false;
        }

        $collections = $this->key($this->nsFor($this->getNamespace(), $this->filter($database)), 'cols');

        return (bool) $this->client->sIsMember($collections, $this->filter($collection));
    }

    #[\Override]
    public function list(): array
    {
        $dbsKey = $this->key($this->nsBase(), 'dbs');
        /** @var array<int, string>|false $names */
        $names = $this->client->sMembers($dbsKey);
        if ($names === false) {
            $names = [];
        }

        $databases = [];
        foreach ($names as $name) {
            $databases[] = new Document(['name' => $name]);
        }

        return $databases;
    }

    #[\Override]
    public function delete(string $name): bool
    {
        $name = $this->filter($name);
        $namespace = $this->getNamespace();
        $dbsKey = $this->key($this->nsBase(), 'dbs');
        $colsKey = $this->key($this->nsFor($namespace, $name), 'cols');

        $this->transaction(function (RedisClient $client) use ($name, $namespace, $dbsKey, $colsKey): void {
            /** @var array<int, string>|false $collections */
            $collections = $client->sMembers($colsKey);
            if (\is_array($collections)) {
                foreach ($collections as $collection) {
                    $this->purgeCollectionKeys($client, $namespace, $name, $collection);
                }
            }

            $client->del($colsKey);
            $client->sRem($dbsKey, $name);
        });

        return true;
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     */
    #[\Override]
    public function createCollection(string $collection, array $attributes = [], array $indexes = []): bool
    {
        $id = $this->filter($collection);
        $colsKey = $this->key($this->ns(), 'cols');
        $metaKey = $this->key($this->ns(), 'meta', $id);
        $idxKey = $this->idxKey($id);

        if ((bool) $this->client->exists($metaKey)) {
            throw new DuplicateException('Collection already exists');
        }

        $attributePayload = [];
        foreach ($attributes as $attribute) {
            $attributePayload[] = self::attributeRecord($attribute->key, $attribute);
        }

        $indexPayload = [];
        foreach ($indexes as $index) {
            $indexPayload[] = [
                Document::ID => $index->key,
                'key' => $index->key,
                'type' => $index->type->value,
                'attributes' => $index->attributes,
                'lengths' => $index->lengths,
                'orders' => self::orderValues($index),
            ];
        }

        $schema = new Document([
            Document::ID => $id,
            'name' => $collection,
            'attributes' => $attributePayload,
            'indexes' => $indexPayload,
        ]);

        $this->transaction(function (RedisClient $client) use ($id, $colsKey, $metaKey, $idxKey, $schema, $attributePayload, $indexPayload): void {
            $client->hMSet($metaKey, [
                'schema' => \json_encode($schema->getArrayCopy(), JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE),
                'attrs' => \json_encode($attributePayload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE),
                'indexes' => \json_encode($indexPayload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE),
                'docCount' => '0',
                'sizeBytes' => '0',
            ]);
            $client->del($idxKey);
            $client->sAdd($colsKey, $id);
        });

        return true;
    }

    /**
     * @return array<string, mixed>
     */
    private static function attributeRecord(string $id, Attribute $attribute): array
    {
        return [
            Document::ID => $id,
            'key' => $id,
            'type' => Attribute::storedType($attribute->type),
            'size' => $attribute->size ?? 0,
            'signed' => $attribute->signed,
            'array' => $attribute->array,
            'required' => $attribute->required,
        ];
    }

    /**
     * @return list<?string>
     */
    private static function orderValues(Index $index): array
    {
        return \array_map(static fn (?OrderDirection $order): ?string => $order?->value, $index->orders);
    }

    #[\Override]
    public function deleteCollection(string $collection): bool
    {
        $id = $this->filter($collection);
        $namespace = $this->getNamespace();
        $database = $this->getDatabase();
        $colsKey = $this->key($this->ns(), 'cols');

        $this->transaction(function (RedisClient $client) use ($id, $namespace, $database, $colsKey): void {
            $this->purgeCollectionKeys($client, $namespace, $database, $id);
            $client->sRem($colsKey, $id);
        });

        return true;
    }

    #[\Override]
    public function analyzeCollection(string $collection): bool
    {
        return false;
    }

    #[\Override]
    public function getSizeOfCollection(string $collection): int
    {
        return $this->computeCollectionSize($collection);
    }

    #[\Override]
    public function getSizeOfCollectionOnDisk(string $collection): int
    {
        return $this->computeCollectionSize($collection);
    }

    #[\Override]
    public function createAttribute(string $collection, Attribute $attribute): bool
    {
        $collection = $this->filter($collection);
        $id = $this->filter($attribute->key);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        $record = self::attributeRecord($id, $attribute);

        $this->transaction(function (RedisClient $client) use ($metaKey, $record): void {
            $attributes = $this->readAttributesField($client, $metaKey);
            $attributes = $this->upsertAttributeRecord($attributes, $record);
            $client->hSet($metaKey, 'attrs', \json_encode($attributes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });

        return true;
    }

    /**
     * @param  list<Attribute>  $attributes
     */
    #[\Override]
    public function createAttributes(string $collection, array $attributes): bool
    {
        foreach ($attributes as $attribute) {
            $this->createAttribute($collection, $attribute);
        }

        return true;
    }

    #[\Override]
    public function updateAttribute(string $collection, string $key, Attribute $attribute): bool
    {
        $collection = $this->filter($collection);
        $id = $this->filter($key);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        if ($attribute->key !== $key) {
            $this->renameAttribute($collection, $id, $attribute->key);
            $id = $this->filter($attribute->key);
        }

        $record = self::attributeRecord($id, $attribute);

        $this->transaction(function (RedisClient $client) use ($metaKey, $record): void {
            $attributes = $this->readAttributesField($client, $metaKey);
            $attributes = $this->upsertAttributeRecord($attributes, $record);
            $client->hSet($metaKey, 'attrs', \json_encode($attributes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });

        return true;
    }

    #[\Override]
    public function deleteAttribute(string $collection, string $key): bool
    {
        $collection = $this->filter($collection);
        $id = $this->filter($key);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            return true;
        }

        $this->transaction(function (RedisClient $client) use ($metaKey, $id): void {
            $attributes = $this->readAttributesField($client, $metaKey);
            $filtered = [];
            foreach ($attributes as $attribute) {
                $existingId = $this->recordIdentifier($attribute);
                if ($this->filter($existingId) === $id) {
                    continue;
                }
                $filtered[] = $attribute;
            }
            $client->hSet($metaKey, 'attrs', \json_encode($filtered, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });

        $this->dropDocumentField($collection, $id);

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

    #[\Override]
    public function renameAttribute(string $collection, string $old, string $new): bool
    {
        $collection = $this->filter($collection);
        $old = $this->filter($old);
        $new = $this->filter($new);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        $this->transaction(function (RedisClient $client) use ($metaKey, $old, $new): void {
            $attributes = $this->readAttributesField($client, $metaKey);
            $touched = false;
            foreach ($attributes as $i => $attribute) {
                $existingId = $this->recordIdentifier($attribute);
                if ($this->filter($existingId) !== $old) {
                    continue;
                }
                $attribute[Document::ID] = $new;
                $attribute['key'] = $new;
                $attributes[$i] = $attribute;
                $touched = true;
            }
            if ($touched) {
                $client->hSet($metaKey, 'attrs', \json_encode($attributes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
            }

            $indexes = $this->readIndexesField($client, $metaKey);
            $renamed = false;
            foreach ($indexes as $position => $index) {
                $indexAttributes = $index['attributes'] ?? null;
                if (! \is_array($indexAttributes)) {
                    continue;
                }
                foreach ($indexAttributes as $offset => $indexAttribute) {
                    if (\is_string($indexAttribute) && ! \str_contains($indexAttribute, '.') && $this->filter($indexAttribute) === $old) {
                        $indexAttributes[$offset] = $new;
                        $renamed = true;
                    }
                }
                $indexes[$position]['attributes'] = $indexAttributes;
            }
            if ($renamed) {
                $client->hSet($metaKey, 'indexes', \json_encode($indexes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
            }
        });

        $this->renameDocumentField($collection, $old, $new);

        return true;
    }

    #[\Override]
    public function createRelationship(string $collection, Relationship $relationship): bool
    {
        $relatedCollection = $relationship->relatedCollection;
        $key = $relationship->key ?? '';
        $twoWayKey = $relationship->twoWayKey ?? '';

        switch ($relationship->type) {
            case RelationshipType::OneToOne:
                $this->registerRelationshipField($collection, $key);
                if ($relationship->twoWay) {
                    $this->registerRelationshipField($relatedCollection, $twoWayKey);
                }
                break;
            case RelationshipType::OneToMany:
                $this->registerRelationshipField($relatedCollection, $twoWayKey);
                break;
            case RelationshipType::ManyToOne:
                $this->registerRelationshipField($collection, $key);
                break;
            case RelationshipType::ManyToMany:
                break;
        }

        return true;
    }

    #[\Override]
    public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
    {
        $relatedCollection = $relationship->relatedCollection;
        $key = $this->filter($relationship->key ?? '');
        $twoWayKey = $this->filter($relationship->twoWayKey ?? '');
        $newKey = $update->key === null ? null : $this->filter($update->key);
        $newTwoWayKey = $update->twoWayKey === null ? null : $this->filter($update->twoWayKey);
        $twoWay = $update->twoWay ?? $relationship->twoWay;

        switch ($relationship->type) {
            case RelationshipType::OneToOne:
                if (($twoWay || $side === RelationshipSide::Parent) && $newKey !== null && $newKey !== $key) {
                    $this->renameAttribute($collection, $key, $newKey);
                }
                if (($twoWay || $side === RelationshipSide::Child) && $newTwoWayKey !== null && $newTwoWayKey !== $twoWayKey) {
                    $this->renameAttribute($relatedCollection, $twoWayKey, $newTwoWayKey);
                }
                break;
            case RelationshipType::OneToMany:
                if ($side === RelationshipSide::Parent) {
                    if ($newTwoWayKey !== null && $newTwoWayKey !== $twoWayKey) {
                        $this->renameAttribute($relatedCollection, $twoWayKey, $newTwoWayKey);
                    }
                } elseif ($newKey !== null && $newKey !== $key) {
                    $this->renameAttribute($collection, $key, $newKey);
                }
                break;
            case RelationshipType::ManyToOne:
                if ($side === RelationshipSide::Child) {
                    if ($newTwoWayKey !== null && $newTwoWayKey !== $twoWayKey) {
                        $this->renameAttribute($relatedCollection, $twoWayKey, $newTwoWayKey);
                    }
                } elseif ($newKey !== null && $newKey !== $key) {
                    $this->renameAttribute($collection, $key, $newKey);
                }
                break;
            case RelationshipType::ManyToMany:
                $junction = $this->resolveJunctionCollection($collection, $relatedCollection, $side);
                if ($junction !== null) {
                    if ($newKey !== null && $newKey !== $key) {
                        $this->renameAttribute($junction, $key, $newKey);
                    }
                    if ($newTwoWayKey !== null && $newTwoWayKey !== $twoWayKey) {
                        $this->renameAttribute($junction, $twoWayKey, $newTwoWayKey);
                    }
                }
                break;
        }

        return true;
    }

    #[\Override]
    public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
    {
        $relatedCollection = $relationship->relatedCollection;
        $key = $this->filter($relationship->key ?? '');
        $twoWayKey = $this->filter($relationship->twoWayKey ?? '');
        $twoWay = $relationship->twoWay;

        switch ($relationship->type) {
            case RelationshipType::OneToOne:
                if ($side === RelationshipSide::Parent) {
                    $this->deleteAttribute($collection, $key);
                    if ($twoWay) {
                        $this->deleteAttribute($relatedCollection, $twoWayKey);
                    }
                } else {
                    $this->deleteAttribute($relatedCollection, $twoWayKey);
                    if ($twoWay) {
                        $this->deleteAttribute($collection, $key);
                    }
                }
                break;
            case RelationshipType::OneToMany:
                if ($side === RelationshipSide::Parent) {
                    $this->deleteAttribute($relatedCollection, $twoWayKey);
                } else {
                    $this->deleteAttribute($collection, $key);
                }
                break;
            case RelationshipType::ManyToOne:
                if ($side === RelationshipSide::Parent) {
                    $this->deleteAttribute($collection, $key);
                } else {
                    $this->deleteAttribute($relatedCollection, $twoWayKey);
                }
                break;
            case RelationshipType::ManyToMany:
                $junction = $this->resolveJunctionCollection($collection, $relatedCollection, $side);
                if ($junction !== null) {
                    $this->deleteCollection($junction);
                }
                break;
        }

        return true;
    }

    #[\Override]
    public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
    {
        $collection = $this->filter($collection);
        $id = $this->filter($index->key);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        $type = $index->type->value;
        $attributes = $index->attributes;
        $lengths = $index->lengths;
        $orders = self::orderValues($index);

        $this->transaction(function (RedisClient $client) use ($metaKey, $collection, $id, $type, $attributes, $lengths, $orders): void {
            $indexes = $this->readIndexesField($client, $metaKey);

            foreach ($indexes as $existing) {
                if (($existing[Document::ID] ?? $existing['key'] ?? null) === $id) {
                    throw new DuplicateException('Index already exists');
                }
            }

            if ($type === IndexType::Unique->value && ! empty($attributes)) {
                $idxKey = $this->idxKey($collection);
                /** @var array<int, string>|false $docIds */
                $docIds = $client->sMembers($idxKey);
                if (\is_array($docIds) && $docIds !== []) {
                    $sharedTables = $this->hasSharedTables();
                    $currentTenant = $sharedTables ? $this->getTenant() : null;
                    $docKeys = [];
                    foreach ($docIds as $docId) {
                        $docKeys[] = $this->docKey($collection, (string) $docId);
                    }
                    /** @var array<int, mixed> $payloads */
                    $payloads = $client->mGet($docKeys);
                    $seen = [];
                    foreach ($payloads as $payload) {
                        if (! \is_string($payload)) {
                            continue;
                        }
                        $document = $this->decode($payload);
                        if ($sharedTables) {
                            $rowTenant = $document->getAttribute(Document::TENANT);
                            if ($rowTenant !== $currentTenant) {
                                continue;
                            }
                        }
                        $signature = [];
                        $hasNull = false;
                        foreach ($attributes as $attribute) {
                            $value = $this->resolveDocumentAttribute($document, (string) $attribute);
                            if ($value === null) {
                                $hasNull = true;
                                break;
                            }
                            $signature[] = $this->normalizeIndexValue($value);
                        }
                        if ($hasNull) {
                            continue;
                        }
                        if ($sharedTables) {
                            \array_unshift($signature, $currentTenant);
                        }
                        $hash = \serialize($signature);
                        if (isset($seen[$hash])) {
                            throw new UniqueException(UniqueException::MESSAGE);
                        }
                        $seen[$hash] = true;
                    }
                }
            }

            $indexes[] = [
                Document::ID => $id,
                'key' => $id,
                'type' => $type,
                'attributes' => $attributes,
                'lengths' => $lengths,
                'orders' => $orders,
            ];

            $client->hSet($metaKey, 'indexes', \json_encode($indexes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });

        return true;
    }

    #[\Override]
    public function deleteIndex(string $collection, string $key): bool
    {
        $collection = $this->filter($collection);
        $id = $this->filter($key);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            return true;
        }

        $this->transaction(function (RedisClient $client) use ($metaKey, $id): void {
            $indexes = $this->readIndexesField($client, $metaKey);
            $filtered = [];
            foreach ($indexes as $index) {
                if (($index[Document::ID] ?? $index['key'] ?? null) === $id) {
                    continue;
                }
                $filtered[] = $index;
            }
            $client->hSet($metaKey, 'indexes', \json_encode($filtered, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });

        return true;
    }

    /**
     * @return list<string>
     */
    #[\Override]
    public function getSharedIndexes(string $collection, int|string|null $owner): array
    {
        if (! $this->hasSharedTables()) {
            return [];
        }

        $metadata = $this->filter(Database::METADATA);
        $id = \strtolower($collection);
        $owned = $owner === null ? '_' : (string) $owner;
        $definitions = [];
        foreach ($this->tenantBuckets($this->client, $this->ns(), 'doc', $this->key($metadata, $id)) as $bucket) {
            if ($bucket !== $owned) {
                $definitions[] = $this->docKey($metadata, $id, $bucket);
            }
        }

        /** @var array<int, mixed> $payloads */
        $payloads = $definitions === [] ? [] : $this->client->mGet($definitions);

        $keys = [];
        foreach ($payloads as $payload) {
            if (\is_string($payload) && $payload !== '') {
                \array_push($keys, ...self::indexKeys($this->decode($payload)->getAttribute(Collection::INDEXES)));
            }
        }

        return $keys;
    }

    #[\Override]
    public function renameIndex(string $collection, string $old, string $new): bool
    {
        $collection = $this->filter($collection);
        $old = $this->filter($old);
        $new = $this->filter($new);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        return $this->transaction(function (RedisClient $client) use ($metaKey, $old, $new): bool {
            $indexes = $this->readIndexesField($client, $metaKey);
            $ids = \array_map(static fn (array $index): mixed => $index[Document::ID] ?? $index['key'] ?? null, $indexes);
            $position = \array_search($old, $ids, true);
            if ($position === false) {
                return \in_array($new, $ids, true);
            }
            $indexes[$position][Document::ID] = $new;
            $indexes[$position]['key'] = $new;
            $client->hSet($metaKey, 'indexes', \json_encode(\array_values($indexes), JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));

            return true;
        }) === true;
    }

    #[\Override]
    public function getDocument(Document $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        $col = $this->filter($collection->getId());
        $key = $this->docKey($col, $id);
        $payload = $this->client->get($key);

        if ((! \is_string($payload) || $payload === '') && $this->hasSharedTables() && $col === Database::METADATA) {
            $key = $this->docKey($col, $id, '_');
            $payload = $this->client->get($key);
        }

        if (! \is_string($payload) || $payload === '') {
            return new Document([]);
        }

        $document = $this->decode($payload);

        if ($this->hasSharedTables()) {
            $rowTenant = $document->getAttribute(Document::TENANT);
            $tenant = $this->getTenant();
            $allowNullTenant = $col === Database::METADATA && $rowTenant === null;
            if (! $allowNullTenant && $rowTenant !== $tenant) {
                return new Document([]);
            }
        }

        if ($forUpdate && $this->inTransaction > 0) {
            $this->locked[$key] = $payload;
        }

        if ($col !== Database::METADATA) {
            $document = $this->surfaceRelationshipAttributes($col, $document);
        }

        $selections = $this->extractSelections($queries);
        if (! empty($selections) && ! \in_array('*', $selections, true)) {
            $document = $this->projectDocument($document, $selections);
        }

        return $document;
    }

    #[\Override]
    public function createDocument(Document $collection, Document $document): Document
    {
        return $this->insertDocument($collection, $document) ?? $document;
    }

    /**
     * @return Document|null The stored document, or null when ignoreDuplicates() skipped it
     */
    private function insertDocument(Document $collection, Document $document): ?Document
    {
        $col = $this->filter($collection->getId());
        $id = $document->getId();
        if ($id === '') {
            $id = Id::unique();
            $document->setAttribute(Document::ID, $id);
        }
        $tenant = $document->getTenant();
        $docKey = $this->docKey($col, $id, $tenant);
        $idxKey = $this->idxKey($col, $tenant);
        $seqKey = $this->seqKey($col, $tenant);
        $permDocKey = $this->permDocKey($col, $id, $tenant);

        return $this->transaction(function (RedisClient $redis) use ($col, $id, $document, $docKey, $idxKey, $seqKey, $permDocKey): ?Document {
            if ((bool) $redis->exists($docKey)) {
                if ($this->isIgnoringDuplicates()) {
                    $existingPayload = $redis->get($docKey);
                    if (\is_string($existingPayload) && $existingPayload !== '') {
                        $existing = $this->decode($existingPayload);
                        $document->setAttribute(Document::SEQUENCE, $existing->getSequence() ?? '');
                    }

                    return null;
                }
                throw new DuplicateException('Document already exists');
            }

            try {
                $this->enforceUniqueIndexes($redis, $col, $document);
            } catch (DuplicateException $e) {
                if ($this->isIgnoringDuplicates()) {
                    return null;
                }
                throw $e;
            }

            $sequence = $document->getSequence();
            if (empty($sequence)) {
                $next = $redis->incr($seqKey);
                $sequence = (string) $next;
            } else {
                $sequence = (string) $sequence;
                $current = $redis->get($seqKey);
                if (! \is_string($current) || (int) $sequence > (int) $current) {
                    $redis->set($seqKey, $sequence);
                }
            }
            $document->setAttribute(Document::SEQUENCE, $sequence);

            $redis->set($docKey, $this->encode($document));
            $redis->sAdd($idxKey, \strtolower($id));

            $this->writePermissions($col, $id, $document);
            $this->journal('createDoc', [
                'collection' => $col,
                'id' => $id,
                'docKey' => $docKey,
                'idxKey' => $idxKey,
                'permDocKey' => $permDocKey,
            ]);

            return $document;
        });
    }

    #[\Override]
    public function createDocuments(Document $collection, array $documents): array
    {
        $created = [];
        foreach ($documents as $document) {
            $inserted = $this->insertDocument($collection, $document);
            if ($inserted !== null) {
                $created[] = $inserted;
            }
        }

        return $created;
    }

    #[\Override]
    public function updateDocument(Document $collection, string $id, Document $document, bool $skipPermissions): Document
    {
        $col = $this->filter($collection->getId());
        $oldKey = $this->docKey($col, $id);
        $idxKey = $this->idxKey($col);

        $useNullTenant = false;
        if ($col === Database::METADATA && $this->hasSharedTables() && $this->getTenant() !== null) {
            if ((bool) $this->client->exists($oldKey) === false) {
                $oldKey = $this->docKey($col, $id, '_');
                $useNullTenant = true;
            }
        }

        return $this->transaction(function (RedisClient $redis) use ($col, $id, $document, $skipPermissions, $oldKey, $idxKey, $useNullTenant): Document {
            $existingPayload = $this->storedPayload($redis->get($oldKey));
            $this->assertUnchanged($oldKey, $existingPayload);
            if ($existingPayload === null) {
                throw new NotFoundException('Document not found');
            }

            $existing = $this->decode($existingPayload);
            if ($col !== Database::METADATA) {
                $existing = $this->surfaceRelationshipAttributes($col, $existing);
            }
            $newId = $document->getId() !== '' ? $document->getId() : $id;
            $newKey = $useNullTenant ? $this->docKey($col, $newId, '_') : $this->docKey($col, $newId);
            $effectiveIdxKey = $useNullTenant ? $this->idxKey($col, '_') : $idxKey;

            if ($newKey !== $oldKey && (bool) $redis->exists($newKey)) {
                throw new DuplicateException('Document already exists');
            }

            $resolved = $this->applyOperators($document->getArrayCopy(), $existing->getArrayCopy());
            $merged = \array_replace($existing->getArrayCopy(), $resolved);
            $merged[Document::ID] = $newId;
            $mergedDocument = new Document($merged);

            $this->enforceUniqueIndexes($redis, $col, $mergedDocument, $id);

            $payload = $this->encode($mergedDocument);

            $this->compareAndSet($redis, $newKey === $oldKey
                ? [new Swap($oldKey, $existingPayload, $payload)]
                : [new Swap($oldKey, $existingPayload, null), new Swap($newKey, null, $payload)]);

            if ($newId !== $id) {
                $redis->sRem($effectiveIdxKey, \strtolower($id));
            }
            $redis->sAdd($effectiveIdxKey, \strtolower($newId));

            $this->journal('updateDoc', [
                'collection' => $col,
                'id' => $id,
                'newId' => $newId,
                'payload' => $existingPayload,
                'docKey' => $oldKey,
                'newDocKey' => $newKey,
                'idxKey' => $effectiveIdxKey,
            ]);

            if (! $skipPermissions) {
                $this->clearPermissions($col, $id);
                if ($newId !== $id) {
                    $this->clearPermissions($col, $newId);
                }
                $this->writePermissions($col, $newId, $mergedDocument);
            }

            return $mergedDocument;
        });
    }

    #[\Override]
    public function updateDocuments(Document $collection, Document $updates, array $documents, array $skipPermissions = []): int
    {
        if (empty($documents)) {
            return 0;
        }

        $changed = $updates->getAttributes();
        $hasCreatedAt = ! empty($updates->getCreatedAt());
        $hasUpdatedAt = ! empty($updates->getUpdatedAt());
        $hasPermissions = $updates->offsetExists(Document::PERMISSIONS);
        if (empty($changed) && ! $hasCreatedAt && ! $hasUpdatedAt && ! $hasPermissions) {
            return 0;
        }

        $col = $this->filter($collection->getId());
        $documents = \array_values($documents);

        return $this->transaction(function (RedisClient $redis) use ($col, $documents, $updates, $changed, $hasCreatedAt, $hasUpdatedAt, $hasPermissions): int {
            $docKeys = [];
            foreach ($documents as $doc) {
                $docKeys[] = $this->docKey($col, $doc->getId());
            }

            $redis->multi(\Redis::PIPELINE);
            foreach ($docKeys as $docKey) {
                $redis->get($docKey);
            }
            $existingPayloads = $redis->exec();
            if (! \is_array($existingPayloads)) {
                $existingPayloads = [];
            }

            $relationshipKeys = [];
            if ($col !== Database::METADATA) {
                $metaKey = $this->key($this->ns(), 'meta', $col);
                $attributes = $this->readAttributesField($redis, $metaKey);
                $relationshipKeys = $this->extractRelationshipKeys($attributes);
            }

            $writes = [];
            foreach ($documents as $i => $doc) {
                $existingPayload = $this->storedPayload($existingPayloads[$i] ?? false);
                $this->assertUnchanged($docKeys[$i], $existingPayload);
                if ($existingPayload === null) {
                    continue;
                }

                $existing = $this->decode($existingPayload);
                if (! empty($relationshipKeys)) {
                    $existing = $this->surfaceRelationshipAttributesUsing($relationshipKeys, $existing);
                }
                $merged = $existing->getArrayCopy();
                $resolved = $this->applyOperators($changed, $merged);
                foreach ($resolved as $attribute => $value) {
                    $merged[$attribute] = $value;
                }
                if ($hasCreatedAt) {
                    $merged[Document::CREATED_AT] = $updates->getCreatedAt();
                }
                if ($hasUpdatedAt) {
                    $merged[Document::UPDATED_AT] = $updates->getUpdatedAt();
                }
                if ($hasPermissions) {
                    $merged[Document::PERMISSIONS] = $updates->getPermissions();
                }

                $writes[] = new Write($doc->getId(), $docKeys[$i], $existingPayload, new Document($merged));
            }

            if ($changed !== []) {
                $this->enforceUniqueIndexesForDocuments(
                    $redis,
                    $col,
                    \array_map(static fn (Write $write): Document => $write->document, $writes),
                    \array_map(static fn (Write $write): string => $write->id, $writes),
                );
            }

            $this->compareAndSet($redis, \array_map($this->swapOf(...), $writes));

            foreach ($writes as $write) {
                $this->journal('updateDoc', [
                    'collection' => $col,
                    'id' => $write->id,
                    'newId' => $write->id,
                    'payload' => $write->payload,
                    'docKey' => $write->key,
                ]);

                if ($hasPermissions) {
                    $this->clearPermissions($col, $write->id);
                    $this->writePermissions($col, $write->id, $write->document);
                }
            }

            return \count($writes);
        });
    }

    #[\Override]
    public function upsertDocument(Document $collection, Change $change): Document
    {
        return $this->upsertDocuments($collection, [$change])[0];
    }

    #[\Override]
    public function upsertDocuments(Document $collection, array $changes, ?string $increase = null): array
    {
        if ($changes === []) {
            return [];
        }

        $col = $this->filter($collection->getId());
        $attribute = $increase ?? '';
        $changes = \array_values($changes);

        return $this->transaction(function (RedisClient $redis) use ($col, $attribute, $changes): array {
            $keys = [];
            foreach ($changes as $change) {
                $keys[] = $this->docKey($col, $change->new->getId(), $change->new->getTenant());
            }

            $redis->multi(\Redis::PIPELINE);
            foreach ($keys as $key) {
                $redis->get($key);
            }
            $existingPayloads = $redis->exec();
            if (! \is_array($existingPayloads)) {
                $existingPayloads = [];
            }

            $relationshipKeys = [];
            if ($col !== Database::METADATA) {
                $metaKey = $this->key($this->ns(), 'meta', $col);
                $attributes = $this->readAttributesField($redis, $metaKey);
                $relationshipKeys = $this->extractRelationshipKeys($attributes);
            }

            $writes = [];
            foreach ($changes as $i => $change) {
                $document = $change->new;
                $id = $document->getId();
                $key = $keys[$i];
                $stored = $this->storedPayload($existingPayloads[$i] ?? false);

                if (! $change->old->isEmpty()) {
                    $this->assertUnchanged($key, $stored);
                }

                if ($stored === null) {
                    $writes[] = new Write($id, $key, null, $document, $document->getTenant());

                    continue;
                }

                if ($change->old->isEmpty()) {
                    throw new DuplicateException('Document already exists');
                }

                $existing = $this->decode($stored);
                if (! empty($relationshipKeys)) {
                    $existing = $this->surfaceRelationshipAttributesUsing($relationshipKeys, $existing);
                }
                $existingArray = $existing->getArrayCopy();
                $resolved = $this->applyOperators($document->getArrayCopy(), $existingArray);
                $merged = \array_replace($existingArray, $resolved);
                $merged[Document::ID] = $id;

                if ($attribute !== '') {
                    $previous = $existing->getAttribute($attribute);
                    $delta = $document->getAttribute($attribute);
                    $previousNumeric = \is_numeric($previous) ? $previous + 0 : 0;
                    $deltaNumeric = \is_numeric($delta) ? $delta + 0 : 0;
                    $merged[$attribute] = $previousNumeric + $deltaNumeric;
                }

                $writes[] = new Write($id, $key, $stored, new Document($merged), $document->getTenant());
            }

            $this->enforceUniqueIndexesInOrder($redis, $col, $writes);

            foreach ($writes as $write) {
                if ($write->payload === null) {
                    $this->prepareCreate($redis, $col, $write);
                }
            }

            $this->compareAndSet($redis, \array_map($this->swapOf(...), $writes));

            foreach ($writes as $write) {
                if ($write->payload !== null) {
                    $this->journal('updateDoc', [
                        'collection' => $col,
                        'id' => $write->id,
                        'newId' => $write->id,
                        'payload' => $write->payload,
                        'docKey' => $write->key,
                    ]);

                    continue;
                }

                $this->journal('createDoc', [
                    'collection' => $col,
                    'id' => $write->id,
                    'docKey' => $write->key,
                    'idxKey' => $this->idxKey($col, $write->tenant),
                    'permDocKey' => $this->permDocKey($col, $write->id, $write->tenant),
                ]);
            }

            $results = [];
            foreach ($writes as $write) {
                if ($write->payload !== null) {
                    $this->clearPermissions($col, $write->id, $write->tenant);
                } else {
                    $redis->sAdd($this->idxKey($col, $write->tenant), \strtolower($write->id));
                }
                $this->writePermissions($col, $write->id, $write->document);

                $results[] = $write->document;
            }

            return $results;
        });
    }

    private function prepareCreate(RedisClient $redis, string $collection, Write $write): void
    {
        $document = $write->document;
        $seqKey = $this->seqKey($collection, $write->tenant);
        $sequence = $document->getSequence();
        if (empty($sequence)) {
            $sequence = (string) $redis->incr($seqKey);
        } else {
            $sequence = (string) $sequence;
            $current = $redis->get($seqKey);
            if (! \is_string($current) || (int) $sequence > (int) $current) {
                $redis->set($seqKey, $sequence);
            }
        }
        $document->setAttribute(Document::SEQUENCE, $sequence);

        foreach ($this->applyOperators($document->getArrayCopy(), []) as $attribute => $value) {
            $document->setAttribute($attribute, $value);
        }
    }

    /**
     * Write every key of a batch in one atomic step, and only while each still holds the payload its swap expects, or
     * is absent when it expects none: a concurrent write in between fails the batch with nothing written.
     *
     * @param list<Swap> $swaps
     *
     * @throws ContentionException When a document was changed or deleted since it was read
     * @throws DuplicateException When a document was stored since it was read as missing
     * @throws TransactionException When the server refused a write, after the script restored the keys it wrote
     * @throws DatabaseException
     */
    private function compareAndSet(RedisClient $redis, array $swaps): void
    {
        if ($swaps === []) {
            return;
        }

        $keys = [];
        $arguments = [];
        foreach ($swaps as $swap) {
            $keys[] = $swap->key;
            $arguments[] = $swap->expected ?? '';
            $arguments[] = $swap->replacement ?? '';
        }

        $result = $redis->eval(self::COMPARE_AND_SET, [...$keys, ...$arguments], \count($keys));
        if ($result === 0) {
            foreach ($swaps as $swap) {
                $this->relock($swap->key, $swap->replacement);
            }

            return;
        }

        $failed = \is_int($result) ? ($swaps[$result - 1] ?? null) : null;
        if ($failed === null) {
            throw new DatabaseException('Failed to write the documents: '.($redis->getLastError() ?? 'unexpected reply'));
        }
        if ($failed->expected === null) {
            throw new DuplicateException('Document already exists');
        }

        throw new ContentionException('Document was changed since it was read');
    }

    private function swapOf(Write $write): Swap
    {
        return new Swap($write->key, $write->payload, $this->encode($write->document));
    }

    private function storedPayload(mixed $payload): ?string
    {
        return \is_string($payload) && $payload !== '' ? $payload : null;
    }

    /**
     * @throws ContentionException When the key no longer holds what the open transaction read for update
     */
    private function assertUnchanged(string $key, ?string $stored): void
    {
        if (\array_key_exists($key, $this->locked) && $this->locked[$key] !== $stored) {
            throw new ContentionException('Document was changed since it was read for update');
        }
    }

    private function relock(string $key, ?string $payload): void
    {
        if (! \array_key_exists($key, $this->locked)) {
            return;
        }
        if ($payload === null) {
            unset($this->locked[$key]);

            return;
        }
        $this->locked[$key] = $payload;
    }

    #[\Override]
    public function getSequences(Document $collection, array $documents): array
    {
        if (empty($documents)) {
            return $documents;
        }

        $col = $this->filter($collection->getId());

        $this->client->multi(\Redis::PIPELINE);
        try {
            $indexes = [];
            foreach ($documents as $index => $doc) {
                if (! empty($doc->getSequence())) {
                    continue;
                }
                $this->client->get($this->docKey($col, $doc->getId(), $doc->getTenant()));
                $indexes[] = $index;
            }
            if ($indexes === []) {
                try {
                    $this->client->discard();
                } catch (\Throwable) {
                    // PIPELINE-mode discard is version-dependent across phpredis.
                }

                return $documents;
            }
            $payloads = $this->client->exec();
        } catch (\Throwable $e) {
            try {
                $this->client->discard();
            } catch (\Throwable) {
                // PIPELINE-mode discard is version-dependent across phpredis.
            }
            throw new TransactionException('Failed to load sequences: '.$e->getMessage(), 0, $e);
        }
        if (! \is_array($payloads)) {
            return $documents;
        }

        foreach ($indexes as $position => $index) {
            $payload = $payloads[$position] ?? false;
            if (! \is_string($payload) || $payload === '') {
                continue;
            }
            $existing = $this->decode($payload);
            $sequence = $existing->getSequence();
            if (! empty($sequence)) {
                $documents[$index]->setAttribute(Document::SEQUENCE, (string) $sequence);
            }
        }

        return $documents;
    }

    #[\Override]
    public function deleteDocument(Document $collection, string $id): bool
    {
        $collectionId = $this->filter($collection->getId());
        $docKey = $this->docKey($collectionId, $id);
        $idxKey = $this->idxKey($collectionId);

        return $this->transaction(function (RedisClient $redis) use ($collectionId, $id, $docKey, $idxKey): bool {
            $payload = $redis->get($docKey);
            if (! \is_string($payload) || $payload === '') {
                return false;
            }

            $this->journal('deleteDoc', [
                'collection' => $collectionId,
                'id' => $id,
                'payload' => $payload,
                'docKey' => $docKey,
                'idxKey' => $idxKey,
            ]);

            $this->clearPermissions($collectionId, $id);
            $redis->del($docKey);
            $this->relock($docKey, null);
            $redis->sRem($idxKey, \strtolower($id));

            return true;
        });
    }

    /**
     * Deletes only the rows that match every one of the deletionFilters().
     *
     * @param  array<string>  $sequences
     * @param  array<string>  $permissionIds
     */
    #[\Override]
    public function deleteDocuments(Document $collection, array $sequences, array $permissionIds): int
    {
        if (empty($sequences) && empty($permissionIds)) {
            return 0;
        }

        $collectionId = $this->filter($collection->getId());
        $indexKey = $this->idxKey($collectionId);
        $queries = $this->deletionFilters();

        return $this->transaction(function (RedisClient $redis) use ($collectionId, $sequences, $permissionIds, $queries, $indexKey): int {
            $sequenceSet = [];
            foreach ($sequences as $sequence) {
                $sequenceSet[(string) $sequence] = true;
            }

            $allIds = $redis->sMembers($indexKey);
            if (! \is_array($allIds)) {
                $allIds = [];
            }

            $documentKeys = [];
            $redis->multi(\Redis::PIPELINE);
            foreach ($allIds as $id) {
                $documentKey = $this->docKey($collectionId, (string) $id);
                $documentKeys[(string) $id] = $documentKey;
                $redis->get($documentKey);
            }
            $payloads = $redis->exec();
            if (! \is_array($payloads)) {
                $payloads = [];
            }

            $deleted = [];
            $kept = [];
            foreach ($allIds as $position => $id) {
                $payload = $payloads[$position] ?? false;
                if (! \is_string($payload) || $payload === '') {
                    continue;
                }
                $document = $this->decode($payload);
                $matchesSequence = isset($sequenceSet[(string) $document->getSequence()]);
                if (! $matchesSequence) {
                    continue;
                }
                if ($this->filterDocumentsByQueries($collectionId, [$document], $queries) === []) {
                    $kept[$document->getId()] = true;

                    continue;
                }
                $deleted[$document->getId()] = ['payload' => $payload, 'documentKey' => $documentKeys[(string) $id]];
            }

            foreach ($deleted as $documentId => $deleteEntry) {
                $deletedKey = $deleteEntry['documentKey'];
                $this->journal('deleteDoc', [
                    'collection' => $collectionId,
                    'id' => (string) $documentId,
                    'payload' => $deleteEntry['payload'],
                    'docKey' => $deletedKey,
                    'idxKey' => $indexKey,
                ]);
                $this->clearPermissions($collectionId, (string) $documentId);
                $redis->del($deletedKey);
                $this->relock($deletedKey, null);
                $redis->sRem($indexKey, \strtolower((string) $documentId));
            }

            foreach ($permissionIds as $permissionId) {
                $documentId = (string) $permissionId;
                if (isset($deleted[$documentId]) || isset($kept[$documentId])) {
                    continue;
                }
                $this->clearPermissions($collectionId, $documentId);
            }

            return \count($deleted);
        });
    }

    #[\Override]
    public function find(Document $collection, array $queries = [], ?int $limit = 25, ?int $offset = null, array $orderAttributes = [], array $orderTypes = [], array $cursor = [], CursorDirection $cursorDirection = CursorDirection::After, PermissionType $forPermission = PermissionType::Read, bool $forUpdate = false): array
    {
        $collectionId = $this->filter($collection->getId());
        $metaKey = $this->key($this->ns(), 'meta', $collectionId);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        return $this->transaction(function (RedisClient $client) use ($collectionId, $queries, $limit, $offset, $orderAttributes, $orderTypes, $cursor, $cursorDirection, $forPermission, $forUpdate): array {
            $sources = $forUpdate && $this->inTransaction > 0 ? [] : null;
            $documents = $this->loadCollectionDocuments($client, $collectionId, $forPermission, $sources);
            $documents = $this->filterDocumentsByQueries($collectionId, $documents, $queries);
            $documents = $this->orderDocuments($documents, $orderAttributes, $orderTypes, $cursorDirection);
            $documents = $this->cursorDocuments($documents, $orderAttributes, $orderTypes, $cursor, $cursorDirection);

            if (! \is_null($offset)) {
                $documents = \array_slice($documents, $offset);
            }
            if (! \is_null($limit)) {
                $documents = \array_slice($documents, 0, $limit);
            }

            if ($sources !== null) {
                $this->lock($collectionId, $documents, $sources);
            }

            $selections = $this->extractSelections($queries);
            if (! empty($selections)) {
                $projected = [];
                foreach ($documents as $document) {
                    $projected[] = $this->projectDocument($document, $selections);
                }
                $documents = $projected;
            }

            if ($cursorDirection === CursorDirection::Before) {
                $documents = \array_reverse($documents);
            }

            return $documents;
        });
    }

    #[\Override]
    public function sum(Document $collection, string $attribute, array $queries = [], ?int $max = null): float|int
    {
        $collectionId = $this->filter($collection->getId());
        $metaKey = $this->key($this->ns(), 'meta', $collectionId);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        return $this->transaction(function (RedisClient $client) use ($collectionId, $attribute, $queries, $max): float|int {
            $documents = $this->loadCollectionDocuments($client, $collectionId, PermissionType::Read);
            $documents = $this->filterDocumentsByQueries($collectionId, $documents, $queries);

            if (! \is_null($max)) {
                $documents = \array_slice($documents, 0, $max);
            }

            $integers = 0;
            $floats = 0.0;
            $isFloat = false;
            foreach ($documents as $document) {
                $value = $this->resolveDocumentAttribute($document, $attribute);
                if ($value === null || ! \is_numeric($value)) {
                    continue;
                }
                if (\is_int($value) || (\is_string($value) && BigInt::isIntegerString($value))) {
                    $integers = BigInt::add($integers, $value);
                } else {
                    $isFloat = true;
                    $floats += (float) $value;
                }
            }

            if ($isFloat) {
                return $floats + (float) $integers;
            }

            if (\is_string($integers)) {
                throw new LimitException('Value out of range');
            }

            return $integers;
        });
    }

    #[\Override]
    public function count(Document $collection, array $queries = [], ?int $max = null): int
    {
        $collectionId = $this->filter($collection->getId());
        $metaKey = $this->key($this->ns(), 'meta', $collectionId);

        if ((bool) $this->client->exists($metaKey) === false) {
            throw new NotFoundException('Collection not found');
        }

        if (
            empty($queries)
            && $this->authorization->getStatus() === false
            && $this->hasSharedTables() === false
        ) {
            $idxKey = $this->idxKey($collectionId);
            $cardinality = $this->client->sCard($idxKey);
            if (\is_int($cardinality)) {
                return $max === null ? $cardinality : \min($max, $cardinality);
            }
        }

        return $this->transaction(function (RedisClient $client) use ($collectionId, $queries, $max): int {
            $documents = $this->loadCollectionDocuments($client, $collectionId, PermissionType::Read);
            $documents = $this->filterDocumentsByQueries($collectionId, $documents, $queries);

            if (! \is_null($max)) {
                $documents = \array_slice($documents, 0, $max);
            }

            return \count($documents);
        });
    }

    #[\Override]
    public function increaseDocumentAttribute(Document $collection, string $id, string $attribute, int|float|string $value, string $updatedAt, int|float|string|null $min = null, int|float|string|null $max = null): bool
    {
        $collectionId = $this->filter($collection->getId());
        $docKey = $this->docKey($collectionId, $id);

        return $this->transaction(function (RedisClient $redis) use ($collectionId, $id, $attribute, $value, $updatedAt, $min, $max, $docKey): bool {
            $payload = $this->storedPayload($redis->get($docKey));
            $this->assertUnchanged($docKey, $payload);
            if ($payload === null) {
                throw new NotFoundException('Document not found');
            }

            $document = $this->decode($payload);
            $current = $document->getAttribute($attribute);
            $exact = (\is_int($current) || (\is_string($current) && BigInt::isIntegerString($current)))
                && (\is_int($value) || (\is_string($value) && BigInt::isIntegerString($value)));
            if ($exact) {
                $current = BigInt::toNative($current);
                $value = BigInt::toNative($value);
                if (! \is_null($min) && BigInt::compare($current, $min) < 0) {
                    return false;
                }
                if (! \is_null($max) && BigInt::compare($current, $max) > 0) {
                    return false;
                }
                $result = BigInt::add($current, $value);
            } else {
                $current = $this->numericOr($current, 0);
                $value = $this->numericOr($value, 0);
                if (! \is_null($min) && $current < $min) {
                    return false;
                }
                if (! \is_null($max) && $current > $max) {
                    return false;
                }
                $result = $current + $value;
            }

            $document->setAttribute($attribute, $result);
            $document->setAttribute(Document::UPDATED_AT, $updatedAt);

            $this->compareAndSet($redis, [new Swap($docKey, $payload, $this->encode($document))]);

            $this->journal('updateDoc', [
                'collection' => $collectionId,
                'id' => $id,
                'newId' => $id,
                'payload' => $payload,
                'docKey' => $docKey,
            ]);

            return true;
        });
    }

    #[\Override]
    public function limits(): Limits
    {
        return $this->limits ??= new Limits(
            string: 4294967295,
            varchar: 16381,
            integer: 4294967295,
            bigInteger: Database::MAX_BIG_INT,
            attributes: 1017,
            indexes: 64,
            defaultAttributes: \count(Database::internalAttributesFor(true)),
            defaultIndexes: \count(Database::INTERNAL_INDEXES),
            indexLength: 1024,
            uidLength: 255,
            documentSize: 0,
            minDateTime: new \DateTime('0001-01-01 00:00:00'),
            maxDateTime: new \DateTime(self::MAX_DATETIME),
            idType: ColumnType::Integer,
            keywords: [],
            internalIndexKeys: [],
            escalatedStringByteCap: false,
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

    #[\Override]
    public function getAttributeWidth(Document $collection): int
    {
        return 0;
    }

    #[\Override]
    public function id(): string
    {
        return '0';
    }

    private function key(string ...$parts): string
    {
        return \implode(self::SEP, $parts);
    }

    private function ns(): string
    {
        return $this->nsFor($this->getNamespace(), $this->getDatabase());
    }

    private function nsFor(string $namespace, string $database): string
    {
        return self::KEY_PREFIX.self::SEP.$namespace.self::SEP.$database;
    }

    private function nsBase(): string
    {
        return self::KEY_PREFIX.self::SEP.$this->getNamespace();
    }

    private function docKey(string $collection, string $id, int|string|null $tenant = null): string
    {
        $id = \strtolower($id);
        if (! $this->hasSharedTables()) {
            return $this->key($this->ns(), 'doc', $collection, $id);
        }

        $bucket = $this->bucketFor($tenant);

        return $this->key($this->ns(), 'doc', 't', $bucket, $collection, $id);
    }

    private function idxKey(string $collection, int|string|null $tenant = null): string
    {
        if (! $this->hasSharedTables()) {
            return $this->key($this->ns(), 'idx', $collection);
        }

        return $this->key($this->ns(), 'idx', 't', $this->bucketFor($tenant), $collection);
    }

    private function seqKey(string $collection, int|string|null $tenant = null): string
    {
        if (! $this->hasSharedTables()) {
            return $this->key($this->ns(), 'seq', $collection);
        }

        return $this->key($this->ns(), 'seq', 't', $this->bucketFor($tenant), $collection);
    }

    private function bucketFor(int|string|null $tenant): string
    {
        if ($tenant === null) {
            $tenant = $this->getTenant();
        }

        return $tenant === null ? '_' : (string) $tenant;
    }

    private function tenantBucket(int|string|null $tenant = null): ?string
    {
        if (! $this->hasSharedTables()) {
            return null;
        }

        return $this->bucketFor($tenant);
    }

    private function permKey(string $collection, string $letter, string $role, int|string|null $tenant = null): string
    {
        $bucket = $this->tenantBucket($tenant);
        if ($bucket !== null) {
            return $this->ns().self::SEP.'perm'.self::SEP.'t'.self::SEP.$bucket.self::SEP.$collection.self::SEP.$letter.self::SEP.$role;
        }

        return $this->ns().self::SEP.'perm'.self::SEP.$collection.self::SEP.$letter.self::SEP.$role;
    }

    private function permDocKey(string $collection, string $id, int|string|null $tenant = null): string
    {
        $id = \strtolower($id);
        $bucket = $this->tenantBucket($tenant);
        if ($bucket !== null) {
            return $this->ns().self::SEP.'perm'.self::SEP.'t'.self::SEP.$bucket.self::SEP.'doc'.self::SEP.$collection.self::SEP.$id;
        }

        return $this->ns().self::SEP.'perm'.self::SEP.'doc'.self::SEP.$collection.self::SEP.$id;
    }

    private function encode(Document $document): string
    {
        return \json_encode(
            $document->getArrayCopy(),
            JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION
        );
    }

    private function decode(string $payload): Document
    {
        try {
            /** @var array<string, mixed> $data */
            $data = \json_decode($payload, true, self::JSON_DECODE_DEPTH, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new DatabaseException('Document decode failed: '.$e->getMessage(), 0, $e);
        }

        return Document::fromStorage($data);
    }

    /**
     * @template T
     * @param callable(RedisClient): T $callback
     * @return T
     */
    protected function transaction(callable $callback): mixed
    {
        try {
            return $callback($this->client);
        } catch (\RedisException $exception) {
            throw new TransactionException('Redis transaction failed: '.$exception->getMessage(), 0, $exception);
        }
    }

    private function writePermissions(string $collection, string $id, Document $document): void
    {
        $id = \strtolower($id);
        $tenant = $document->getTenant();

        $byRole = [];
        foreach ([PermissionType::Create, PermissionType::Read, PermissionType::Update, PermissionType::Delete] as $type) {
            foreach ($document->getPermissionsByType($type) as $role) {
                $byRole[(string) $role][] = $this->actionLetter($type);
            }
        }

        if ($byRole === []) {
            return;
        }

        $hashKey = $this->permDocKey($collection, $id, $tenant);
        $hashFields = [];
        $writes = [];
        foreach ($byRole as $role => $letters) {
            $unique = \array_values(\array_unique($letters));
            \sort($unique);
            $hashFields[$role] = \implode(',', $unique);
            foreach ($unique as $letter) {
                $writes[] = [$role, $letter, $this->permKey($collection, $letter, $role, $tenant)];
            }
        }

        $this->client->multi(\Redis::PIPELINE);
        try {
            foreach ($writes as [, , $setKey]) {
                $this->client->sAdd($setKey, $id);
            }
            $this->client->hMSet($hashKey, $hashFields);
            $this->client->sAdd($this->grantsKey($this->ns(), $collection), $hashKey, ...\array_column($writes, 2));
            $this->client->exec();
        } catch (\Throwable $e) {
            try {
                $this->client->discard();
            } catch (\Throwable) {
                // ignore
            }
            throw $e;
        }

        foreach ($writes as [$role, $letter, $setKey]) {
            $this->journal('createPerm', [
                'collection' => $collection,
                'id' => $id,
                'role' => $role,
                'letter' => $letter,
                'permKey' => $setKey,
                'permDocKey' => $hashKey,
            ]);
        }
    }

    private function clearPermissions(string $collection, string $id, int|string|null $tenant = null): void
    {
        $id = \strtolower($id);
        $hashKey = $this->permDocKey($collection, $id, $tenant);
        /** @var array<string, string>|false $hash */
        $hash = $this->client->hGetAll($hashKey);
        if ($hash === false || $hash === []) {
            return;
        }

        $removals = [];
        foreach ($hash as $role => $letterCsv) {
            if ($letterCsv === '') {
                continue;
            }
            foreach (\explode(',', $letterCsv) as $letter) {
                $removals[] = [$role, $letter, $this->permKey($collection, $letter, $role, $tenant)];
            }
        }

        $this->client->multi(\Redis::PIPELINE);
        try {
            foreach ($removals as [, , $setKey]) {
                $this->client->sRem($setKey, $id);
            }
            $this->client->del($hashKey);
            $this->client->sRem($this->grantsKey($this->ns(), $collection), $hashKey);
            $this->client->exec();
        } catch (\Throwable $e) {
            try {
                $this->client->discard();
            } catch (\Throwable) {
                // ignore
            }
            throw $e;
        }

        foreach ($removals as [$role, $letter, $setKey]) {
            $this->journal('deletePerm', [
                'collection' => $collection,
                'id' => $id,
                'role' => $role,
                'letter' => $letter,
                'previous' => $hash[$role] ?? '',
                'permKey' => $setKey,
                'permDocKey' => $hashKey,
            ]);
        }
    }

    /**
     * @param array<int, string> $ids
     * @return array<int, string>
     */
    private function applyPermissionFilter(string $collection, array $ids, PermissionType $action): array
    {
        if ($ids === []) {
            return $ids;
        }
        if ($this->authorization->getStatus() === false) {
            return $ids;
        }

        $roles = $this->authorization->getRoles();
        if ($roles === []) {
            return [];
        }

        $letter = $this->actionLetter($action);
        $keys = [];
        foreach ($roles as $role) {
            $keys[] = $this->permKey($collection, $letter, $role);
        }

        if (\count($keys) === 1) {
            /** @var array<int, string>|false $allowed */
            $allowed = $this->client->sMembers($keys[0]);
        } else {
            $first = \array_shift($keys);
            /** @var array<int, string>|false $allowed */
            $allowed = $this->client->sUnion($first, ...$keys);
        }
        if ($allowed === false || $allowed === []) {
            return [];
        }

        $allowedSet = \array_flip($allowed);

        return \array_values(\array_filter($ids, static fn (string $id): bool => isset($allowedSet[$id])));
    }

    private function actionLetter(PermissionType $action): string
    {
        return match ($action) {
            PermissionType::Read => 'r',
            PermissionType::Create => 'c',
            PermissionType::Update => 'u',
            PermissionType::Delete => 'd',
            PermissionType::Write => 'w',
        };
    }

    /**
     * @param array<string, mixed> $payload
     */
    protected function journal(string $operation, array $payload): void
    {
        if ($this->inTransaction === 0) {
            return;
        }
        $this->journalStack[\count($this->journalStack) - 1][] = [
            'op' => $operation,
            'payload' => $payload,
        ];
    }

    /**
     * @param array<string, mixed> $payload
     */
    private function payloadString(array $payload, string $key): ?string
    {
        $value = $payload[$key] ?? null;

        return \is_string($value) ? $value : null;
    }

    /**
     * @param array<string, mixed> $payload
     */
    private function payloadStringOr(array $payload, string $key, string $default): string
    {
        $value = $payload[$key] ?? null;

        return \is_string($value) ? $value : $default;
    }

    private function stringOrEmpty(mixed $value): string
    {
        return \is_string($value) ? $value : '';
    }

    private function numericOr(mixed $value, int|float $default): int|float
    {
        return \is_numeric($value) ? $value + 0 : $default;
    }

    private function intOr(mixed $value, int $default): int
    {
        return \is_numeric($value) ? (int) $value : $default;
    }

    /**
     * @param array<string, mixed> $record
     */
    private function recordIdentifier(array $record): string
    {
        $id = $record[Document::ID] ?? null;
        if (\is_string($id)) {
            return $id;
        }
        $key = $record['key'] ?? null;

        return \is_string($key) ? $key : '';
    }

    protected function rollbackJournal(): void
    {
        $frame = \array_pop($this->journalStack);
        if ($frame === null) {
            return;
        }

        for ($i = \count($frame) - 1; $i >= 0; $i--) {
            $entry = $frame[$i];
            $operation = $entry['op'];
            $payload = $entry['payload'];

            switch ($operation) {
                case 'createDoc':
                    $collection = $this->payloadStringOr($payload, 'collection', '');
                    $id = $this->payloadStringOr($payload, 'id', '');
                    $this->rawDeleteDoc(
                        $collection,
                        $id,
                        $this->payloadString($payload, 'docKey'),
                        $this->payloadString($payload, 'idxKey'),
                        $this->payloadString($payload, 'permDocKey'),
                    );
                    break;

                case 'deleteDoc':
                    $collection = $this->payloadStringOr($payload, 'collection', '');
                    $id = $this->payloadStringOr($payload, 'id', '');
                    $beforePayload = $this->payloadStringOr($payload, 'payload', '');
                    $this->rawRestoreDoc(
                        $collection,
                        $id,
                        $beforePayload,
                        $this->payloadString($payload, 'docKey'),
                        $this->payloadString($payload, 'idxKey'),
                    );
                    break;

                case 'updateDoc':
                    $collection = $this->payloadStringOr($payload, 'collection', '');
                    $id = $this->payloadStringOr($payload, 'id', '');
                    $beforePayload = $this->payloadStringOr($payload, 'payload', '');
                    $docKey = $this->payloadString($payload, 'docKey') ?? $this->docKey($collection, $id);
                    $this->client->set($docKey, $beforePayload);
                    $this->relock($docKey, $beforePayload);
                    $newId = $this->payloadString($payload, 'newId');
                    if ($newId !== null && $newId !== $id) {
                        $newDocKey = $this->payloadString($payload, 'newDocKey') ?? $this->docKey($collection, $newId);
                        if ($newDocKey !== $docKey) {
                            $this->client->del($newDocKey);
                            $this->relock($newDocKey, null);
                        }
                        $idxKey = $this->payloadString($payload, 'idxKey') ?? $this->idxKey($collection);
                        $this->client->sRem($idxKey, \strtolower($newId));
                        $this->client->sAdd($idxKey, \strtolower($id));
                    }
                    break;

                case 'createPerm':
                    $collection = $this->payloadStringOr($payload, 'collection', '');
                    $letter = $this->payloadStringOr($payload, 'letter', '');
                    $role = $this->payloadStringOr($payload, 'role', '');
                    $id = $this->payloadStringOr($payload, 'id', '');
                    $setKey = $this->payloadString($payload, 'permKey') ?? $this->permKey($collection, $letter, $role);
                    $hashKey = $this->payloadString($payload, 'permDocKey') ?? $this->permDocKey($collection, $id);
                    $this->client->sRem($setKey, $id);
                    $this->client->hDel($hashKey, $role);
                    break;

                case 'deletePerm':
                    $collection = $this->payloadStringOr($payload, 'collection', '');
                    $letter = $this->payloadStringOr($payload, 'letter', '');
                    $role = $this->payloadStringOr($payload, 'role', '');
                    $id = $this->payloadStringOr($payload, 'id', '');
                    $setKey = $this->payloadString($payload, 'permKey') ?? $this->permKey($collection, $letter, $role);
                    $hashKey = $this->payloadString($payload, 'permDocKey') ?? $this->permDocKey($collection, $id);
                    $this->client->sAdd($setKey, $id);
                    $previous = $this->payloadString($payload, 'previous');
                    if ($previous !== null && $previous !== '') {
                        $this->client->hSet($hashKey, $role, $previous);
                    }
                    break;

                default:
                    throw new TransactionException('Unknown journal op: '.$operation);
            }
        }
    }

    private function rawDeleteDoc(string $collection, string $id, ?string $docKey = null, ?string $idxKey = null, ?string $permDocKey = null): void
    {
        $lowerId = \strtolower($id);
        $docKey ??= $this->docKey($collection, $lowerId);
        $this->client->del($docKey);
        $this->relock($docKey, null);
        $this->client->sRem($idxKey ?? $this->idxKey($collection), $lowerId);
        $this->client->del($permDocKey ?? $this->permDocKey($collection, $lowerId));
    }

    private function rawRestoreDoc(string $collection, string $id, string $payload, ?string $docKey = null, ?string $idxKey = null): void
    {
        $lowerId = \strtolower($id);
        $docKey ??= $this->docKey($collection, $lowerId);
        $this->client->set($docKey, $payload);
        $this->relock($docKey, $payload);
        $this->client->sAdd($idxKey ?? $this->idxKey($collection), $lowerId);
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    private function readAttributesField(RedisClient $client, string $metaKey): array
    {
        $raw = $client->hGet($metaKey, 'attrs');
        if (! \is_string($raw) || $raw === '') {
            return [];
        }
        /** @var array<int, array<string, mixed>> $decoded */
        $decoded = \json_decode($raw, true, self::JSON_DECODE_DEPTH, JSON_THROW_ON_ERROR);

        return \array_values($decoded);
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    private function readIndexesField(RedisClient $client, string $metaKey): array
    {
        $raw = $client->hGet($metaKey, 'indexes');
        if (! \is_string($raw) || $raw === '') {
            return [];
        }
        $decoded = \json_decode($raw, true, self::JSON_DECODE_DEPTH, JSON_THROW_ON_ERROR);
        if (! \is_array($decoded)) {
            return [];
        }

        /** @var array<int, array<string, mixed>> $decoded */
        return $decoded;
    }

    /**
     * @param array<int, array<string, mixed>> $attributes
     * @param array<string, mixed> $record
     * @return array<int, array<string, mixed>>
     */
    private function upsertAttributeRecord(array $attributes, array $record): array
    {
        $targetId = $this->stringOrEmpty($record[Document::ID] ?? '');
        $replaced = false;
        foreach ($attributes as $i => $existing) {
            $existingId = $this->recordIdentifier($existing);
            if ($existingId !== $targetId) {
                continue;
            }
            $attributes[$i] = $record;
            $replaced = true;
            break;
        }
        if (! $replaced) {
            $attributes[] = $record;
        }

        return \array_values($attributes);
    }

    private function enforceUniqueIndexes(RedisClient $client, string $collection, Document $document, ?string $excludeId = null): void
    {
        $this->enforceUniqueIndexesForDocuments($client, $collection, [$document], $excludeId === null ? [] : [$excludeId]);
    }

    /**
     * Rejects a write when two of its documents share a unique value, or when one shares a
     * unique value with a stored document it does not replace.
     *
     * @param array<int, Document> $documents
     * @param array<int, string> $replacedIds the stored id each document overwrites, by document position
     */
    private function enforceUniqueIndexesForDocuments(RedisClient $client, string $collection, array $documents, array $replacedIds): void
    {
        $uniqueIndexes = $this->uniqueIndexAttributes($client, $collection);
        if ($uniqueIndexes === []) {
            return;
        }

        $sharedTables = $this->hasSharedTables();
        $claimed = [];
        $replaced = [];
        $tenants = [];
        foreach ($documents as $position => $document) {
            $tenant = $sharedTables ? ($document->getTenant() ?? $this->getTenant()) : null;
            $idxKey = $this->idxKey($collection, $tenant);
            $tenants[$idxKey] = $tenant;
            if (isset($replacedIds[$position])) {
                $replaced[$idxKey][\strtolower($replacedIds[$position])] = true;
            }
            foreach ($this->uniqueSignatures($document, $uniqueIndexes, $tenant) as $index => $signature) {
                if (isset($claimed[$idxKey][$index][$signature])) {
                    throw new UniqueException(UniqueException::MESSAGE);
                }
                $claimed[$idxKey][$index][$signature] = true;
            }
        }

        foreach ($claimed as $idxKey => $signatures) {
            [$owners] = $this->storedUniqueValues($client, $collection, $idxKey, $tenants[$idxKey], $uniqueIndexes, $replaced[$idxKey] ?? []);
            foreach ($owners as $index => $values) {
                if (\array_intersect_key($values, $signatures[$index] ?? []) !== []) {
                    throw new UniqueException(UniqueException::MESSAGE);
                }
            }
        }
    }

    /**
     * Rejects an upsert batch as writing its documents one after another would: each is checked against the stored
     * documents and the batch documents before it, and a document that replaces a stored one frees its id's values.
     *
     * @param list<Write> $writes
     */
    private function enforceUniqueIndexesInOrder(RedisClient $client, string $collection, array $writes): void
    {
        $uniqueIndexes = $this->uniqueIndexAttributes($client, $collection);
        if ($uniqueIndexes === []) {
            return;
        }

        $sharedTables = $this->hasSharedTables();
        $owners = [];
        $held = [];
        foreach ($writes as $write) {
            $tenant = $sharedTables ? ($write->document->getTenant() ?? $this->getTenant()) : null;
            $idxKey = $this->idxKey($collection, $tenant);
            if (! isset($owners[$idxKey])) {
                [$owners[$idxKey], $held[$idxKey]] = $this->storedUniqueValues($client, $collection, $idxKey, $tenant, $uniqueIndexes);
            }

            $id = \strtolower($write->id);
            $signatures = $this->uniqueSignatures($write->document, $uniqueIndexes, $tenant);
            foreach ($signatures as $index => $signature) {
                $owner = $owners[$idxKey][$index][$signature] ?? null;
                if ($owner !== null && ($write->payload === null || $owner !== $id)) {
                    throw new UniqueException(UniqueException::MESSAGE);
                }
            }

            foreach ($held[$idxKey][$id] ?? [] as $index => $signature) {
                unset($owners[$idxKey][$index][$signature]);
            }
            $held[$idxKey][$id] = $signatures;
            foreach ($signatures as $index => $signature) {
                $owners[$idxKey][$index][$signature] = $id;
            }
        }
    }

    /**
     * The unique values the stored documents of one tenant's bucket hold: by index and value the lowercased id of the
     * document holding it, and by that id its values.
     *
     * @param array<int, array<int, string>> $uniqueIndexes
     * @param array<string, true> $skipped lowercased ids whose stored documents are left out
     * @return array{array<int, array<string, string>>, array<string, array<int, string>>}
     */
    private function storedUniqueValues(RedisClient $client, string $collection, string $idxKey, int|string|null $tenant, array $uniqueIndexes, array $skipped = []): array
    {
        /** @var array<int, string>|false $docIds */
        $docIds = $client->sMembers($idxKey);
        $ids = [];
        $docKeys = [];
        foreach (\is_array($docIds) ? $docIds : [] as $docId) {
            $id = \strtolower((string) $docId);
            if (isset($skipped[$id])) {
                continue;
            }
            $ids[] = $id;
            $docKeys[] = $this->docKey($collection, (string) $docId, $tenant);
        }
        if ($docKeys === []) {
            return [[], []];
        }

        $owners = [];
        $held = [];
        /** @var array<int, mixed>|false $payloads */
        $payloads = $client->mGet($docKeys);
        foreach (\is_array($payloads) ? $payloads : [] as $position => $payload) {
            if (! \is_string($payload) || $payload === '') {
                continue;
            }
            $existing = $this->decode($payload);
            if ($this->hasSharedTables() && $existing->getTenant() !== $tenant) {
                continue;
            }
            $id = $ids[$position];
            $held[$id] = $this->uniqueSignatures($existing, $uniqueIndexes, $tenant);
            foreach ($held[$id] as $index => $signature) {
                $owners[$index][$signature] = $id;
            }
        }

        return [$owners, $held];
    }

    /**
     * @return array<int, array<int, string>>
     */
    private function uniqueIndexAttributes(RedisClient $client, string $collection): array
    {
        $uniqueIndexes = [];
        foreach ($this->readIndexesField($client, $this->key($this->ns(), 'meta', $collection)) as $index) {
            if (($index['type'] ?? '') !== IndexType::Unique->value) {
                continue;
            }
            $attributes = $index['attributes'] ?? [];
            if (empty($attributes) || ! \is_array($attributes)) {
                continue;
            }
            $names = [];
            foreach ($attributes as $attribute) {
                if (\is_string($attribute) && $attribute !== '') {
                    $names[] = $attribute;
                }
            }
            if ($names !== []) {
                $uniqueIndexes[] = $names;
            }
        }

        return $uniqueIndexes;
    }

    /**
     * Signatures of the unique values a document holds, by index position. An index where the
     * document holds a null is left out: nulls never collide.
     *
     * @param array<int, array<int, string>> $uniqueIndexes
     * @return array<int, string>
     */
    private function uniqueSignatures(Document $document, array $uniqueIndexes, int|string|null $tenant): array
    {
        $signatures = [];
        foreach ($uniqueIndexes as $index => $attributes) {
            $signature = [];
            foreach ($attributes as $attribute) {
                $value = $this->resolveDocumentAttribute($document, $attribute);
                if ($value === null) {
                    continue 2;
                }
                $signature[] = $this->normalizeIndexValue($value);
            }
            if ($this->hasSharedTables()) {
                \array_unshift($signature, $tenant);
            }
            $signatures[$index] = \serialize($signature);
        }

        return $signatures;
    }

    private function purgeCollectionKeys(RedisClient $client, string $namespace, string $database, string $collection): void
    {
        $collection = $this->filter($collection);
        $prefix = $this->nsFor($namespace, $database);
        $grantsKey = $this->grantsKey($prefix, $collection);

        /** @var array<int, string>|false $registered */
        $registered = $client->sMembers($grantsKey);
        $keys = \is_array($registered) ? $registered : [];

        $buckets = [null, ...$this->tenantBuckets($client, $prefix, 'idx', $collection), ...$this->tenantBuckets($client, $prefix, 'seq', $collection)];
        foreach (\array_unique($buckets) as $bucket) {
            $idxKey = $this->scopedKey($prefix, 'idx', $bucket, $collection);
            $keys[] = $idxKey;
            $keys[] = $this->scopedKey($prefix, 'seq', $bucket, $collection);

            /** @var array<int, string>|false $docIds */
            $docIds = $client->sMembers($idxKey);
            if (! \is_array($docIds) || $docIds === []) {
                continue;
            }

            $permDocKeys = [];
            foreach ($docIds as $docId) {
                $keys[] = $this->scopedKey($prefix, 'doc', $bucket, $collection, (string) $docId);
                $permDocKeys[] = $this->scopedKey($prefix, 'perm', $bucket, 'doc', $collection, (string) $docId);
            }
            \array_push($keys, ...$permDocKeys, ...$this->roleSetKeys($client, $prefix, $bucket, $collection, $permDocKeys));
        }

        $keys[] = $this->key($prefix, 'meta', $collection);
        $keys[] = $grantsKey;
        foreach (\array_chunk(\array_values(\array_unique($keys)), self::SCAN_BATCH_SIZE) as $batch) {
            $client->del(...$batch);
        }
    }

    private function grantsKey(string $prefix, string $collection): string
    {
        return $this->key($prefix, 'grants', $collection);
    }

    /**
     * @param  array<int, string>  $permDocKeys
     * @return array<int, string>
     */
    private function roleSetKeys(RedisClient $client, string $prefix, ?string $bucket, string $collection, array $permDocKeys): array
    {
        if ($permDocKeys === []) {
            return [];
        }

        $client->multi(\Redis::PIPELINE);
        foreach ($permDocKeys as $permDocKey) {
            $client->hGetAll($permDocKey);
        }
        $grantsByDocument = $client->exec();

        $keys = [];
        foreach (\is_array($grantsByDocument) ? $grantsByDocument : [] as $grants) {
            foreach (\is_array($grants) ? $grants : [] as $role => $letters) {
                foreach (\explode(',', \is_string($letters) ? $letters : '') as $letter) {
                    if ($letter !== '') {
                        $keys[] = $this->scopedKey($prefix, 'perm', $bucket, $collection, $letter, (string) $role);
                    }
                }
            }
        }

        return $keys;
    }

    /**
     * The registered permission keys of the collection that belong to the tenant bucket. A bucket
     * never contains the separator, so one bucket's scope is never a prefix of another's.
     *
     * @return array<int, string>
     */
    private function registeredGrantKeys(RedisClient $client, string $prefix, ?string $bucket, string $collection): array
    {
        /** @var array<int, string>|false $registered */
        $registered = $client->sMembers($this->grantsKey($prefix, $collection));
        $keys = \is_array($registered) ? $registered : [];

        if ($bucket === null) {
            return $keys;
        }

        $scope = $this->scopedKey($prefix, 'perm', $bucket).self::SEP;

        return \array_values(\array_filter($keys, static fn (string $key): bool => \str_starts_with($key, $scope)));
    }

    private function scopedKey(string $prefix, string $family, ?string $bucket, string ...$parts): string
    {
        $scope = $bucket === null ? [] : ['t', $bucket];

        return $this->key($prefix, $family, ...$scope, ...$parts);
    }

    /**
     * Tenant buckets that hold a {family}:t:{bucket}:{collection} key. A bucket never contains the
     * separator, so a key the pattern also matches for another layout is skipped.
     *
     * @return array<int, string>
     */
    private function tenantBuckets(RedisClient $client, string $prefix, string $family, string $collection): array
    {
        $head = $this->key($prefix, $family, 't').self::SEP;
        $tail = self::SEP.$collection;
        $buckets = [];
        $cursor = null;
        do {
            /** @var array<int, string>|false $batch */
            $batch = $client->scan($cursor, $head.'*'.$tail, self::SCAN_BATCH_SIZE);
            foreach (\is_array($batch) ? $batch : [] as $key) {
                if (! \str_starts_with($key, $head) || ! \str_ends_with($key, $tail)) {
                    continue;
                }
                $bucket = \substr($key, \strlen($head), -\strlen($tail));
                if ($bucket !== '' && ! \str_contains($bucket, self::SEP)) {
                    $buckets[] = $bucket;
                }
            }
        } while ($cursor !== 0 && $cursor !== null);

        return $buckets;
    }

    private function computeCollectionSize(string $collection): int
    {
        $collection = $this->filter($collection);
        $prefix = $this->ns();
        $metaKey = $this->key($prefix, 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            return 0;
        }

        $bucket = $this->tenantBucket();
        $idxKey = $this->idxKey($collection);
        $keys = [$metaKey, $idxKey];

        /** @var array<int, string>|false $docIds */
        $docIds = $this->client->sMembers($idxKey);
        $permDocKeys = [];
        foreach (\is_array($docIds) ? $docIds : [] as $docId) {
            $keys[] = $this->docKey($collection, (string) $docId);
            $permDocKeys[] = $this->permDocKey($collection, (string) $docId);
        }
        \array_push(
            $keys,
            ...$permDocKeys,
            ...$this->roleSetKeys($this->client, $prefix, $bucket, $collection, $permDocKeys),
            ...$this->registeredGrantKeys($this->client, $prefix, $bucket, $collection),
        );

        $total = 0;
        foreach (\array_unique($keys) as $key) {
            $total += $this->measureKey($key);
        }

        return $total;
    }

    private function measureKey(string $key): int
    {
        try {
            /** @var int|false|null $usage */
            $usage = $this->client->rawCommand('MEMORY', 'USAGE', $key);
            if (\is_int($usage)) {
                return $usage;
            }
        } catch (\Throwable) {
            // Fall through to the structural fallback below.
        }

        $type = $this->client->type($key);
        switch ($type) {
            case RedisClient::REDIS_STRING:
                $value = $this->client->get($key);

                return \is_string($value) ? \strlen($value) + \strlen($key) : 0;
            case RedisClient::REDIS_HASH:
                $entries = $this->client->hGetAll($key);
                $bytes = \strlen($key);
                if (\is_array($entries)) {
                    foreach ($entries as $field => $value) {
                        $bytes += \strlen((string) $field) + \strlen((string) $value);
                    }
                }

                return $bytes;
            case RedisClient::REDIS_SET:
                $members = $this->client->sMembers($key);
                $bytes = \strlen($key);
                if (\is_array($members)) {
                    foreach ($members as $member) {
                        $bytes += \strlen((string) $member);
                    }
                }

                return $bytes;
            default:
                return 0;
        }
    }

    private function registerRelationshipField(string $collection, string $field): void
    {
        $collection = $this->filter($collection);
        $field = $this->filter($field);
        $metaKey = $this->key($this->ns(), 'meta', $collection);

        if ((bool) $this->client->exists($metaKey) === false) {
            return;
        }

        $record = [
            Document::ID => $field,
            'key' => $field,
            'type' => ColumnType::Relationship->value,
            'size' => 0,
            'signed' => true,
            'array' => false,
            'required' => false,
        ];

        $this->transaction(function (RedisClient $client) use ($metaKey, $record): void {
            $attributes = $this->readAttributesField($client, $metaKey);
            $attributes = $this->upsertAttributeRecord($attributes, $record);
            $client->hSet($metaKey, 'attrs', \json_encode($attributes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE));
        });
    }

    private function renameDocumentField(string $collection, string $oldKey, string $newKey): void
    {
        $oldKey = $this->filter($oldKey);
        $newKey = $this->filter($newKey);

        if ($oldKey === $newKey) {
            return;
        }

        $this->rewriteDocuments($collection, static function (array $fields) use ($oldKey, $newKey): ?array {
            if (! \array_key_exists($oldKey, $fields)) {
                return null;
            }

            $fields[$newKey] = $fields[$oldKey];
            unset($fields[$oldKey]);

            return $fields;
        });
    }

    private function dropDocumentField(string $collection, string $field): void
    {
        $field = $this->filter($field);

        $this->rewriteDocuments($collection, static function (array $fields) use ($field): ?array {
            if (! \array_key_exists($field, $fields)) {
                return null;
            }

            unset($fields[$field]);

            return $fields;
        });
    }

    /**
     * Rewrite the stored fields of every document of a collection, each only while it still holds what was read:
     * a document a concurrent write changed is read and rewritten again, so neither write is lost.
     *
     * @param  Closure(array<string, mixed>): (array<string, mixed>|null)  $rewrite  Given a document's fields, returns them rewritten, or null to leave the document as stored
     */
    private function rewriteDocuments(string $collection, Closure $rewrite): void
    {
        $collection = $this->filter($collection);
        $idxKey = $this->idxKey($collection);

        $this->transaction(function (RedisClient $client) use ($collection, $idxKey, $rewrite): void {
            /** @var array<int, string>|false $docIds */
            $docIds = $client->sMembers($idxKey);
            if (! \is_array($docIds) || $docIds === []) {
                return;
            }

            foreach ($docIds as $docId) {
                $docKey = $this->docKey($collection, $docId);
                while (true) {
                    $payload = $this->storedPayload($client->get($docKey));
                    if ($payload === null) {
                        break;
                    }

                    /** @var array<string, mixed> $fields */
                    $fields = \json_decode($payload, true, self::JSON_DECODE_DEPTH, JSON_THROW_ON_ERROR);
                    $rewritten = $rewrite($fields);
                    if ($rewritten === null) {
                        break;
                    }

                    try {
                        $this->compareAndSet($client, [new Swap(
                            $docKey,
                            $payload,
                            \json_encode($rewritten, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION),
                        )]);

                        break;
                    } catch (ContentionException) {
                        continue;
                    }
                }
            }
        });
    }

    private function resolveJunctionCollection(string $collection, string $relatedCollection, RelationshipSide $side): ?string
    {
        $collectionDoc = $this->loadMetadataDocument($collection);
        $relatedDoc = $this->loadMetadataDocument($relatedCollection);
        if ($collectionDoc === null || $relatedDoc === null) {
            return null;
        }

        $collectionSequence = $collectionDoc->getSequence();
        $relatedSequence = $relatedDoc->getSequence();
        if ($collectionSequence === null || $relatedSequence === null || $collectionSequence === '' || $relatedSequence === '') {
            return null;
        }

        return $side === RelationshipSide::Parent
            ? '_'.$collectionSequence.'_'.$relatedSequence
            : '_'.$relatedSequence.'_'.$collectionSequence;
    }

    private function loadMetadataDocument(string $collection): ?Document
    {
        $id = $this->filter($collection);
        $payload = $this->client->get($this->docKey(Database::METADATA, $id));
        if ((! \is_string($payload) || $payload === '') && $this->hasSharedTables()) {
            $payload = $this->client->get($this->docKey(Database::METADATA, $id, '_'));
        }
        if (! \is_string($payload) || $payload === '') {
            return null;
        }

        return $this->decode($payload);
    }

    private function surfaceRelationshipAttributes(string $collection, Document $document): Document
    {
        if ($collection === Database::METADATA) {
            return $document;
        }

        $metaKey = $this->key($this->ns(), 'meta', $this->filter($collection));
        $attributes = $this->readAttributesField($this->client, $metaKey);
        $relationshipKeys = $this->extractRelationshipKeys($attributes);
        if ($relationshipKeys === []) {
            return $document;
        }

        return $this->surfaceRelationshipAttributesUsing($relationshipKeys, $document);
    }

    /**
     * @param array<int, string> $relationshipKeys
     */
    private function surfaceRelationshipAttributesUsing(array $relationshipKeys, Document $document): Document
    {
        if ($relationshipKeys === []) {
            return $document;
        }

        $payload = $document->getArrayCopy();
        foreach ($relationshipKeys as $key) {
            if (! \array_key_exists($key, $payload)) {
                $document->setAttribute($key, null);
            }
        }

        return $document;
    }

    /**
     * @param array<int, array<string, mixed>> $attributes
     * @return array<int, string>
     */
    private function extractRelationshipKeys(array $attributes): array
    {
        $keys = [];
        foreach ($attributes as $attribute) {
            if (($attribute['type'] ?? null) !== ColumnType::Relationship->value) {
                continue;
            }
            $key = $this->recordIdentifier($attribute);
            if ($key === '') {
                continue;
            }
            $keys[] = $key;
        }

        return $keys;
    }

    /**
     * @param array<int, string>|null $sources Filled, when given, with the payload each loaded document was decoded from, by its object id
     * @return array<int, Document>
     */
    private function loadCollectionDocuments(RedisClient $client, string $collection, PermissionType $forPermission, ?array &$sources = null): array
    {
        $idxKey = $this->idxKey($collection);
        /** @var array<int, string>|false $ids */
        $ids = $client->sMembers($idxKey);
        if (! \is_array($ids) || empty($ids)) {
            return [];
        }

        if ($this->authorization->getStatus()) {
            $ids = $this->applyPermissionFilter($collection, $ids, $forPermission);
            if (empty($ids)) {
                return [];
            }
        }

        $keys = [];
        foreach ($ids as $id) {
            $keys[] = $this->docKey($collection, (string) $id);
        }

        /** @var array<int, mixed> $payloads */
        $payloads = $client->mGet($keys);
        $sharedTables = $this->hasSharedTables();
        $tenant = $sharedTables ? $this->getTenant() : null;
        $allowNullTenant = $sharedTables && $collection === Database::METADATA;

        $relationshipKeys = [];
        if ($collection !== Database::METADATA) {
            $metaKey = $this->key($this->ns(), 'meta', $this->filter($collection));
            $attributes = $this->readAttributesField($client, $metaKey);
            $relationshipKeys = $this->extractRelationshipKeys($attributes);
        }

        $documents = [];
        foreach ($payloads as $payload) {
            if (! \is_string($payload) || $payload === '') {
                continue;
            }
            $document = $this->decode($payload);

            if ($sharedTables) {
                $rowTenant = $document->getAttribute(Document::TENANT);
                $crossTenant = $rowTenant !== $tenant
                    && ! ($allowNullTenant && $rowTenant === null);
                if ($crossTenant) {
                    continue;
                }
            }

            if (! empty($relationshipKeys)) {
                $document = $this->surfaceRelationshipAttributesUsing($relationshipKeys, $document);
            }

            if ($sources !== null) {
                $sources[\spl_object_id($document)] = $payload;
            }

            $documents[] = $document;
        }

        return $documents;
    }

    /**
     * @param array<int, Document> $documents
     * @param array<int, string> $sources
     */
    private function lock(string $collection, array $documents, array $sources): void
    {
        foreach ($documents as $document) {
            $source = $sources[\spl_object_id($document)] ?? null;
            if ($source !== null) {
                $this->locked[$this->docKey($collection, $document->getId())] = $source;
            }
        }
    }

    /**
     * @param array<int, Document> $documents
     * @param array<Query> $queries
     * @return array<int, Document>
     */
    private function filterDocumentsByQueries(string $collection, array $documents, array $queries): array
    {
        if (empty($documents)) {
            return [];
        }

        $effective = [];
        foreach ($queries as $query) {
            $method = $query->getMethod();
            if (\in_array($method, [
                Method::Select,
                Method::OrderAsc,
                Method::OrderDesc,
                Method::OrderRandom,
                Method::Limit,
                Method::Offset,
                Method::CursorAfter,
                Method::CursorBefore,
            ], true)) {
                continue;
            }
            $effective[] = $query;
        }

        if (empty($effective)) {
            return \array_values($documents);
        }

        $output = [];
        foreach ($documents as $document) {
            $matched = true;
            foreach ($effective as $query) {
                if (! $this->matchesDocument($document, $query)) {
                    $matched = false;
                    break;
                }
            }
            if ($matched) {
                $output[] = $document;
            }
        }

        return $output;
    }

    private function matchesDocument(Document $document, Query $query): bool
    {
        $method = $query->getMethod();

        if ($method === Method::And) {
            foreach ($query->getValues() as $sub) {
                if (! ($sub instanceof Query) || ! $this->matchesDocument($document, $sub)) {
                    return false;
                }
            }

            return true;
        }

        if ($method === Method::Or) {
            foreach ($query->getValues() as $sub) {
                if ($sub instanceof Query && $this->matchesDocument($document, $sub)) {
                    return true;
                }
            }

            return false;
        }

        $attribute = $query->getAttribute();
        $value = $this->resolveDocumentAttribute($document, $attribute);
        $values = $query->getValues();

        if ($query->isObjectAttribute() && ! \str_contains($attribute, '.')) {
            return $this->matchesDocumentObject($value, $query);
        }

        switch ($method) {
            case Method::Equal:
                if ($value === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($candidate === null) {
                        continue;
                    }
                    if ($this->valuesEqual($value, $candidate)) {
                        return true;
                    }
                }

                return false;

            case Method::NotEqual:
                if ($value === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($candidate === null) {
                        return false;
                    }
                    if ($this->valuesEqual($value, $candidate)) {
                        return false;
                    }
                }

                return true;

            case Method::LessThan:
                return $value !== null && $value < $values[0];

            case Method::LessThanEqual:
                return $value !== null && $value <= $values[0];

            case Method::GreaterThan:
                return $value !== null && $value > $values[0];

            case Method::GreaterThanEqual:
                return $value !== null && $value >= $values[0];

            case Method::IsNull:
                return $value === null;

            case Method::IsNotNull:
                return $value !== null;

            case Method::Between:
                return $value !== null && $value >= $values[0] && $value <= $values[1];

            case Method::NotBetween:
                if ($value === null) {
                    return false;
                }

                return $value < $values[0] || $value > $values[1];

            case Method::StartsWith:
                return \is_string($value) && isset($values[0]) && \is_string($values[0]) && \str_starts_with($value, $values[0]);

            case Method::NotStartsWith:
                if ($value === null) {
                    return false;
                }

                return ! \is_string($value) || ! isset($values[0]) || ! \is_string($values[0]) || ! \str_starts_with($value, $values[0]);

            case Method::EndsWith:
                return \is_string($value) && isset($values[0]) && \is_string($values[0]) && \str_ends_with($value, $values[0]);

            case Method::NotEndsWith:
                if ($value === null) {
                    return false;
                }

                return ! \is_string($value) || ! isset($values[0]) || ! \is_string($values[0]) || ! \str_ends_with($value, $values[0]);

            case Method::Contains:
            case Method::ContainsAny:
                $haystack = $this->coerceArrayValue($value);
                if ($haystack === null && \is_string($value)) {
                    foreach ($values as $needle) {
                        if (\is_string($needle) && \stripos($value, $needle) !== false) {
                            return true;
                        }
                    }

                    return false;
                }
                if (! \is_array($haystack)) {
                    return false;
                }
                foreach ($values as $needle) {
                    foreach ($haystack as $item) {
                        if ($this->valuesEqual($item, $needle)) {
                            return true;
                        }
                    }
                }

                return false;

            case Method::NotContains:
                if ($value === null) {
                    return false;
                }

                return ! $this->matchesDocument($document, new Query(Method::Contains, $attribute, $values));

            case Method::ContainsAll:
                $haystack = $this->coerceArrayValue($value);
                if (! \is_array($haystack)) {
                    return false;
                }
                foreach ($values as $needle) {
                    $found = false;
                    foreach ($haystack as $item) {
                        if ($this->valuesEqual($item, $needle)) {
                            $found = true;
                            break;
                        }
                    }
                    if (! $found) {
                        return false;
                    }
                }

                return true;

            case Method::Search:
                if (! \is_string($value)) {
                    return false;
                }
                $needle = $this->stringOrEmpty($values[0] ?? '');
                if ($needle === '') {
                    return false;
                }

                return $this->matchesFulltextRedis($value, $needle);

            case Method::NotSearch:
                if ($value === null) {
                    return false;
                }
                if (! \is_string($value)) {
                    return true;
                }
                $needle = $this->stringOrEmpty($values[0] ?? '');
                if ($needle === '') {
                    return true;
                }

                return ! $this->matchesFulltextRedis($value, $needle);

            case Method::Regex:
                if (! \is_string($value)) {
                    return false;
                }
                $pattern = $this->stringOrEmpty($values[0] ?? '');
                $delimited = '#'.\str_replace('#', '\\#', $pattern).'#u';
                $matched = @\preg_match($delimited, $value);
                if ($matched === false && \preg_last_error() === PREG_INTERNAL_ERROR) {
                    throw new QueryException('Invalid regular expression');
                }

                return $matched === 1;
        }

        throw new QueryException('Query method not supported by Redis adapter: '.$method->value);
    }

    private function matchesDocumentObject(mixed $value, Query $query): bool
    {
        $haystack = $this->decodeObjectishValue($value);
        $values = $query->getValues();
        $method = $query->getMethod();

        switch ($method) {
            case Method::Equal:
                if ($haystack === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($this->jsonContainment($haystack, $candidate)) {
                        return true;
                    }
                }

                return false;

            case Method::NotEqual:
                if ($haystack === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($this->jsonContainment($haystack, $candidate)) {
                        return false;
                    }
                }

                return true;

            case Method::Contains:
            case Method::ContainsAny:
                if ($haystack === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($this->jsonContainment($haystack, $this->wrapScalarObjectCandidate($candidate))) {
                        return true;
                    }
                }

                return false;

            case Method::ContainsAll:
                if ($haystack === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if (! $this->jsonContainment($haystack, $this->wrapScalarObjectCandidate($candidate))) {
                        return false;
                    }
                }

                return true;

            case Method::NotContains:
                if ($haystack === null) {
                    return false;
                }
                foreach ($values as $candidate) {
                    if ($this->jsonContainment($haystack, $this->wrapScalarObjectCandidate($candidate))) {
                        return false;
                    }
                }

                return true;

            case Method::IsNull:
                return $value === null;

            case Method::IsNotNull:
                return $value !== null;
        }

        throw new QueryException('Query method '.$method->value.' not supported for object attributes');
    }

    /**
     * @param array<int, Document> $documents
     * @param array<string> $orderAttributes
     * @param array<OrderDirection> $orderTypes
     * @return array<int, Document>
     */
    private function orderDocuments(array $documents, array $orderAttributes, array $orderTypes, CursorDirection $cursorDirection): array
    {
        foreach ($orderTypes as $type) {
            if ($type === OrderDirection::Random) {
                \shuffle($documents);

                return $documents;
            }
        }

        $reverse = $cursorDirection === CursorDirection::Before;

        if (empty($orderAttributes)) {
            \usort($documents, function (Document $a, Document $b) use ($reverse): int {
                $av = $a->getAttribute(Document::SEQUENCE, 0);
                $bv = $b->getAttribute(Document::SEQUENCE, 0);
                $av = \is_numeric($av) ? $av + 0 : 0;
                $bv = \is_numeric($bv) ? $bv + 0 : 0;
                if ($av === $bv) {
                    return 0;
                }
                $cmp = ($av < $bv) ? -1 : 1;

                return $reverse ? -$cmp : $cmp;
            });

            return $documents;
        }

        $directions = [];
        foreach ($orderAttributes as $index => $attribute) {
            $direction = $orderTypes[$index] ?? OrderDirection::Asc;
            if ($reverse) {
                $direction = $direction === OrderDirection::Asc ? OrderDirection::Desc : OrderDirection::Asc;
            }
            $directions[$index] = $direction === OrderDirection::Asc ? 1 : -1;
        }

        \usort($documents, function (Document $a, Document $b) use ($orderAttributes, $directions): int {
            foreach ($orderAttributes as $i => $attribute) {
                $av = $this->resolveDocumentAttribute($a, $attribute);
                $bv = $this->resolveDocumentAttribute($b, $attribute);
                if ($av === $bv) {
                    continue;
                }
                if ($av === null) {
                    $cmp = -1;
                } elseif ($bv === null) {
                    $cmp = 1;
                } else {
                    $cmp = ($av < $bv) ? -1 : 1;
                }

                return $cmp * $directions[$i];
            }

            return 0;
        });

        return $documents;
    }

    /**
     * @param array<int, Document> $documents
     * @param array<string> $orderAttributes
     * @param array<OrderDirection> $orderTypes
     * @param array<string, mixed> $cursor
     * @return array<int, Document>
     */
    private function cursorDocuments(array $documents, array $orderAttributes, array $orderTypes, array $cursor, CursorDirection $cursorDirection): array
    {
        if (empty($cursor)) {
            return $documents;
        }

        if (empty($orderAttributes)) {
            $orderAttributes = [Document::SEQUENCE];
            $orderTypes = [OrderDirection::Asc];
        }

        $reverse = $cursorDirection === CursorDirection::Before;
        $resolved = [];
        foreach ($orderAttributes as $index => $attribute) {
            $direction = $orderTypes[$index] ?? OrderDirection::Asc;
            if ($reverse) {
                $direction = $direction === OrderDirection::Asc ? OrderDirection::Desc : OrderDirection::Asc;
            }
            $resolved[] = new CursorBoundary($attribute, $direction, $cursor[$attribute] ?? null);
        }

        $output = [];
        foreach ($documents as $document) {
            foreach ($resolved as $entry) {
                $current = $this->resolveDocumentAttribute($document, $entry->field);
                $reference = $entry->reference;
                $ascending = $entry->direction === OrderDirection::Asc;
                if ($current === $reference) {
                    continue;
                }
                if ($current === null) {
                    if (! $ascending) {
                        $output[] = $document;
                    }

                    continue 2;
                }
                if ($reference === null) {
                    if ($ascending) {
                        $output[] = $document;
                    }

                    continue 2;
                }
                if ($ascending ? ($current > $reference) : ($current < $reference)) {
                    $output[] = $document;
                }

                continue 2;
            }
        }

        return $output;
    }

    private function resolveDocumentAttribute(Document $document, string $attribute): mixed
    {
        if ($document->offsetExists($attribute)) {
            return $document->getAttribute($attribute);
        }

        $filtered = $this->filter($attribute);
        if ($filtered !== $attribute && $document->offsetExists($filtered)) {
            return $document->getAttribute($filtered);
        }

        if (! \str_contains($attribute, '.')) {
            return null;
        }

        [$head, $rest] = \explode('.', $attribute, 2);
        $value = $document->getAttribute($head);
        if (\is_string($value) && $value !== '' && ($value[0] === '{' || $value[0] === '[')) {
            $decoded = \json_decode($value, true);
            if (\is_array($decoded)) {
                $value = $decoded;
            }
        }
        if ($value instanceof Document) {
            $value = $value->getArrayCopy();
        }

        return $this->traverseNestedPath($value, $rest);
    }

    private function traverseNestedPath(mixed $value, string $path): mixed
    {
        foreach (\explode('.', $path) as $part) {
            if ($value instanceof Document) {
                $value = $value->getArrayCopy();
            }
            if (\is_array($value) && \array_key_exists($part, $value)) {
                $value = $value[$part];

                continue;
            }

            return null;
        }

        return $value;
    }

    private function normalizeIndexValue(mixed $value): mixed
    {
        if (\is_bool($value)) {
            return $value ? 1 : 0;
        }
        if (\is_array($value)) {
            return \json_encode($value);
        }
        if (\is_string($value) && \is_numeric($value)) {
            return $value + 0;
        }

        return $value;
    }

    private function valuesEqual(mixed $a, mixed $b): bool
    {
        if ($a === $b) {
            return true;
        }
        if (\is_numeric($a) && \is_numeric($b)) {
            return $a + 0 === $b + 0;
        }

        return false;
    }

    /**
     * @return array<mixed>|null
     */
    private function coerceArrayValue(mixed $value): ?array
    {
        if (\is_array($value)) {
            return $value;
        }
        if (\is_string($value) && $value !== '' && ($value[0] === '[' || $value[0] === '{')) {
            $decoded = \json_decode($value, true);

            return \is_array($decoded) ? $decoded : null;
        }

        return null;
    }

    private function decodeObjectishValue(mixed $value): mixed
    {
        if ($value === null) {
            return null;
        }
        if (\is_array($value)) {
            return $value;
        }
        if ($value instanceof Document) {
            return $value->getArrayCopy();
        }
        if (\is_string($value) && $value !== '' && ($value[0] === '{' || $value[0] === '[')) {
            $decoded = \json_decode($value, true);
            if (\is_array($decoded)) {
                return $decoded;
            }
        }

        return $value;
    }

    private function jsonContainment(mixed $haystack, mixed $candidate): bool
    {
        if (\is_array($haystack) && \array_is_list($haystack)) {
            if (\is_array($candidate) && \array_is_list($candidate)) {
                foreach ($candidate as $needle) {
                    $matched = false;
                    foreach ($haystack as $item) {
                        if ($this->jsonContainment($item, $needle)) {
                            $matched = true;
                            break;
                        }
                    }
                    if (! $matched) {
                        return false;
                    }
                }

                return true;
            }
            foreach ($haystack as $item) {
                if ($this->jsonContainment($item, $candidate)) {
                    return true;
                }
            }

            return false;
        }
        if (\is_array($haystack) && \is_array($candidate)) {
            foreach ($candidate as $key => $value) {
                if (! \array_key_exists($key, $haystack)) {
                    return false;
                }
                if (! $this->jsonContainment($haystack[$key], $value)) {
                    return false;
                }
            }

            return true;
        }
        if ($haystack === $candidate) {
            return true;
        }
        if (\is_numeric($haystack) && \is_numeric($candidate)) {
            return $haystack + 0 === $candidate + 0;
        }

        return false;
    }

    private function wrapScalarObjectCandidate(mixed $candidate): mixed
    {
        if (! \is_array($candidate) || \count($candidate) !== 1) {
            return $candidate;
        }
        $key = \array_key_first($candidate);
        $value = $candidate[$key];
        if (\is_array($value)) {
            return $candidate;
        }

        return [$key => [$value]];
    }

    private function matchesFulltextRedis(string $haystack, string $needle): bool
    {
        if (\preg_match('/^"(.*)"$/u', \trim($needle), $matches) === 1) {
            $phrase = \mb_strtolower($matches[1]);
            if ($phrase === '') {
                return false;
            }

            return \str_contains(\mb_strtolower($haystack), $phrase);
        }

        $haystackTokens = $this->tokenizeForSearch($haystack);
        $needleTokens = $this->tokenizeForSearch($needle);
        if (empty($needleTokens) || empty($haystackTokens)) {
            return false;
        }
        $set = \array_flip($haystackTokens);
        foreach ($needleTokens as $token) {
            if (\str_ends_with($token, '*')) {
                $prefix = \substr($token, 0, -1);
                if ($prefix === '') {
                    continue;
                }
                foreach ($haystackTokens as $candidate) {
                    if (\str_starts_with($candidate, $prefix)) {
                        return true;
                    }
                }

                continue;
            }
            if (isset($set[$token])) {
                return true;
            }
        }

        return false;
    }

    /**
     * @return array<int, string>
     */
    private function tokenizeForSearch(string $text): array
    {
        $lower = \mb_strtolower($text);
        $parts = \preg_split('/[^\p{L}\p{N}*]+/u', $lower) ?: [];

        return \array_values(\array_filter($parts, fn (string $p): bool => $p !== ''));
    }

    /**
     * @param array<Query> $queries
     * @return array<int, string>
     */
    protected function extractSelections(array $queries): array
    {
        $selections = [];
        foreach ($queries as $query) {
            if ($query->getMethod() !== Method::Select) {
                continue;
            }
            foreach ($query->getValues() as $value) {
                if (\is_string($value)) {
                    $selections[] = $value;
                }
            }
        }

        return $selections;
    }

    /**
     * @param array<int, string> $selections
     */
    private function projectDocument(Document $document, array $selections): Document
    {
        if (\in_array('*', $selections, true)) {
            return $document;
        }

        $projected = [];
        foreach ($document->getArrayCopy() as $field => $value) {
            if (\str_starts_with($field, '$') || \str_starts_with($field, '_')) {
                $projected[$field] = $value;

                continue;
            }
            if (\in_array($field, $selections, true)) {
                $projected[$field] = $value;
            }
        }

        return new Document($projected);
    }

    /**
     * @param array<string, mixed> $attributes
     * @param array<string, mixed> $existing
     * @return array<string, mixed>
     */
    protected function applyOperators(array $attributes, array $existing): array
    {
        $result = [];
        foreach ($attributes as $attribute => $value) {
            if (Operator::isOperator($value)) {
                /** @var Operator $value */
                $result[$attribute] = $this->applyOperator($existing[$attribute] ?? null, $value);

                continue;
            }
            $result[$attribute] = $value;
        }

        return $result;
    }

    protected function applyOperator(mixed $current, Operator $operator): mixed
    {
        $values = $operator->getValues();
        $method = $operator->getMethod();
        $exact = BigInt::calculateOutsideNative($method, $current ?? 0, $values[0] ?? 1);
        if ($exact !== null) {
            $bound = $values[1] ?? null;
            if ($method === OperatorType::Modulo || ! \is_numeric($bound) || (\is_float($bound) && ! \is_finite($bound))) {
                return $exact;
            }

            $limit = BigInt::integralValue($bound);
            if ($limit === null) {
                throw new OperatorException("Cannot apply {$method->value} operator: max/min limit must be a whole number, got {$bound}");
            }

            return $this->applyNumericLimit(
                $current ?? 0,
                $exact,
                $limit,
                \in_array($method, [OperatorType::Increment, OperatorType::Multiply, OperatorType::Power], true)
            );
        }

        switch ($method) {
            case OperatorType::Increment:
                $by = $this->numericOr($values[0] ?? 1, 1);
                $max = $values[1] ?? null;
                $base = $this->numericOr($current, 0);

                return $this->applyNumericLimit($base, $base + $by, $max, true);

            case OperatorType::Decrement:
                $by = $this->numericOr($values[0] ?? 1, 1);
                $min = $values[1] ?? null;
                $base = $this->numericOr($current, 0);

                return $this->applyNumericLimit($base, $base - $by, $min, false);

            case OperatorType::Multiply:
                $by = $this->numericOr($values[0] ?? 1, 1);
                $max = $values[1] ?? null;
                $base = $this->numericOr($current, 0);

                return $this->applyNumericLimit($base, $base * $by, $max, true);

            case OperatorType::Divide:
                $by = $values[0] ?? 1;
                $min = $values[1] ?? null;
                if (! \is_numeric($by) || $by == 0) {
                    return $current;
                }
                $base = $this->numericOr($current, 0);

                return $this->applyNumericLimit($base, $base / ($by + 0), $min, false);

            case OperatorType::Modulo:
                $by = $values[0] ?? 1;
                if (! \is_numeric($by) || $by == 0) {
                    return $current;
                }
                $base = \is_numeric($current) ? (int) $current : 0;

                return $base % (int) $by;

            case OperatorType::Power:
                $by = $this->numericOr($values[0] ?? 1, 1);
                $max = $values[1] ?? null;
                $base = $this->numericOr($current, 0);
                if (($base == 0 && $by < 0) || ($base < 0 && \floor($by) != $by)) {
                    if (\is_numeric($max)) {
                        return $base;
                    }

                    throw new LimitException('Value out of range');
                }

                $candidate = $base ** $by;
                if (! \is_finite((float) $candidate)) {
                    if (\is_numeric($max)) {
                        return $base;
                    }

                    throw new LimitException('Value out of range');
                }

                return $this->applyNumericLimit($base, $candidate, $max, true);

            case OperatorType::StringConcat:
                return $this->stringOrEmpty($current).$this->stringOrEmpty($values[0] ?? '');

            case OperatorType::StringReplace:
                $search = $this->stringOrEmpty($values[0] ?? '');
                $replace = $this->stringOrEmpty($values[1] ?? '');
                if ($current === null) {
                    return null;
                }

                return \str_replace($search, $replace, $this->stringOrEmpty($current));

            case OperatorType::Toggle:
                return ! (bool) $current;

            case OperatorType::ArrayAppend:
                $list = $this->coerceArray($current);

                return [...$list, ...\array_values($values)];

            case OperatorType::ArrayPrepend:
                $list = $this->coerceArray($current);

                return [...\array_values($values), ...$list];

            case OperatorType::ArrayInsert:
                $list = $this->coerceArray($current);
                $index = $this->intOr($values[0] ?? 0, 0);
                $value = $values[1] ?? null;
                if ($index < 0) {
                    $index = 0;
                }
                if ($index > \count($list)) {
                    $index = \count($list);
                }
                \array_splice($list, $index, 0, [$value]);

                return $list;

            case OperatorType::ArrayRemove:
                $list = $this->coerceArray($current);
                $needle = $values[0] ?? null;

                return \array_values(\array_filter($list, fn ($item) => $item !== $needle));

            case OperatorType::ArrayUnique:
                $list = $this->coerceArray($current);

                return \array_values(\array_unique($list, SORT_REGULAR));

            case OperatorType::ArrayIntersect:
                $list = $this->coerceArray($current);
                $other = \array_values($values);

                return \array_values(\array_filter($list, fn ($item) => \in_array($item, $other, false)));

            case OperatorType::ArrayDiff:
                $list = $this->coerceArray($current);
                $other = \array_values($values);

                return \array_values(\array_filter($list, fn ($item) => ! \in_array($item, $other, false)));

            case OperatorType::ArrayFilter:
                $list = $this->coerceArray($current);
                $condition = $this->stringOrEmpty($values[0] ?? '');
                $compare = $values[1] ?? null;

                return \array_values(\array_filter($list, fn ($item) => $this->matchesArrayFilter($item, $condition, $compare)));

            case OperatorType::DateAddDays:
                $days = $this->intOr($values[0] ?? 0, 0);

                return $this->shiftDate($current, $days * 86400);

            case OperatorType::DateSubDays:
                $days = $this->intOr($values[0] ?? 0, 0);

                return $this->shiftDate($current, -$days * 86400);

            case OperatorType::DateSetNow:
                return DateTime::now();
        }
    }

    protected function applyNumericLimit(mixed $original, mixed $candidate, mixed $bound, bool $isUpper): int|float|string
    {
        if (BigInt::isIntegerValue($original) && BigInt::isIntegerValue($candidate) && BigInt::isIntegerValue($bound)) {
            $crossed = $isUpper
                ? BigInt::compare($candidate, $bound) > 0
                : BigInt::compare($candidate, $bound) < 0;

            return $crossed ? BigInt::toNative($original) : BigInt::toNative($candidate);
        }

        $numericOriginal = \is_numeric($original) ? $original + 0 : 0;
        $numericCandidate = \is_numeric($candidate) ? $candidate + 0 : 0;

        if (\is_numeric($bound)) {
            $numericBound = $bound + 0;
            if (($isUpper && $numericCandidate > $numericBound) || (! $isUpper && $numericCandidate < $numericBound)) {
                return $numericOriginal;
            }
        }

        return $this->preserveNumericType($numericOriginal, $numericCandidate);
    }

    protected function preserveNumericType(int|float $original, int|float $result): int|float
    {
        if (\is_int($original) && \is_float($result) && $result === (float) (int) $result) {
            return (int) $result;
        }

        return $result;
    }

    /**
     * @return array<mixed>
     */
    protected function coerceArray(mixed $value): array
    {
        if (\is_array($value)) {
            return \array_values($value);
        }
        if (\is_string($value) && $value !== '') {
            $decoded = \json_decode($value, true);
            if (\is_array($decoded)) {
                return \array_values($decoded);
            }
        }

        return [];
    }

    protected function matchesArrayFilter(mixed $item, string $condition, mixed $compare): bool
    {
        return match ($condition) {
            Method::Equal->value => $item == $compare,
            Method::NotEqual->value => $item != $compare,
            Method::GreaterThan->value => \is_numeric($item) && \is_numeric($compare) && $item + 0 > $compare + 0,
            Method::GreaterThanEqual->value => \is_numeric($item) && \is_numeric($compare) && $item + 0 >= $compare + 0,
            Method::LessThan->value => \is_numeric($item) && \is_numeric($compare) && $item + 0 < $compare + 0,
            Method::LessThanEqual->value => \is_numeric($item) && \is_numeric($compare) && $item + 0 <= $compare + 0,
            Method::IsNull->value => $item === null,
            Method::IsNotNull->value => $item !== null,
            default => true,
        };
    }

    protected function shiftDate(mixed $current, int $seconds): ?string
    {
        if ($current === null) {
            return null;
        }
        $stringified = $this->stringOrEmpty($current);
        try {
            $base = new \DateTime($stringified);
        } catch (\Throwable) {
            return $stringified === '' ? null : $stringified;
        }
        $base->modify(($seconds >= 0 ? '+' : '').$seconds.' seconds');

        return DateTime::format($base);
    }
}
