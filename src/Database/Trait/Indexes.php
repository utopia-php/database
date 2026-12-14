<?php

namespace Utopia\Database\Trait;

use Closure;
use Exception;
use Throwable;
use Utopia\Console;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Conflict as ConflictException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Refused as RefusedException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Index;
use Utopia\Database\Schema;
use Utopia\Database\Storage;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;

trait Indexes
{
    /**
     * @return Index The index as stored
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws IndexException
     * @throws LimitException
     * @throws NotFoundException
     * @throws RefusedException When the adapter does not create the index
     * @throws StructureException
     * @throws UniqueException
     * @throws Exception
     */
    public function createIndex(string $collection, Index $index): Index
    {
        return $this->storeIndexes($collection, [$index])[0];
    }

    /**
     * Every index is validated before any is created, and the metadata is written once. When the engine fails
     * part way, the indexes this call already created are dropped again.
     *
     * @param  list<Index>  $indexes
     * @return list<Index> The indexes as stored
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws IndexException
     * @throws LimitException
     * @throws NotFoundException
     * @throws RefusedException When the adapter does not create an index
     * @throws StructureException
     * @throws UniqueException
     * @throws Exception
     */
    public function createIndexes(string $collection, array $indexes): array
    {
        if ($indexes === []) {
            return [];
        }

        $stored = $this->storeIndexes($collection, $indexes);

        $listeners = $this->listens(Event::IndexesCreate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Index\BatchCreated($collection, $stored), $listeners);
        }

        return $stored;
    }

    /**
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws NotFoundException
     * @throws RefusedException When the adapter does not rename the index
     * @throws StructureException
     */
    public function renameIndex(string $collection, string $old, string $new): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $indexes = $definition->indexes();

        $position = self::indexPosition($indexes, $old);
        if ($position === null) {
            throw new NotFoundException('Index not found');
        }

        if (self::indexPosition($indexes, $new) !== null) {
            throw new DuplicateException('Index name already used');
        }

        $renamed = $indexes[$position]->withKey($new);
        \array_splice($indexes, $position, 1, [$renamed]);
        $this->writeIndexList($definition, $indexes);

        try {
            $renamedInSchema = $this->adapter->renameIndex($definition->getId(), $old, $new);
        } catch (Throwable $error) {
            $this->completePriorIndexRename($definition->getId(), $old, $new, $error);
            $renamedInSchema = true;
        }

        if (! $renamedInSchema) {
            throw new RefusedException("Failed to rename index '{$old}' to '{$new}'");
        }

        $this->updateMetadata(
            collection: $definition,
            rollbackOperation: fn () => $this->adapter->renameIndex($definition->getId(), $new, $old),
            shouldRollback: true,
            operationDescription: "index rename '{$old}' to '{$new}'"
        );

        $this->purgeCommittedCollection($definition->getId());

        $listeners = $this->listens(Event::IndexRename);
        if ($listeners !== []) {
            $this->dispatch(new Event\Index\Renamed($definition->getId(), $old, $renamed), $listeners);
        }
    }

    /**
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws NotFoundException
     * @throws RefusedException When the adapter does not drop the index
     * @throws StructureException
     */
    public function deleteIndex(string $collection, string $key): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $indexes = $definition->indexes();

        $position = self::indexPosition($indexes, $key);
        if ($position === null) {
            throw new NotFoundException('Index not found');
        }

        $deleted = $indexes[$position];

        $deletedInSchema = $this->deleteIndexFromSchema($definition->getId(), $key);

        unset($indexes[$position]);
        $this->writeIndexList($definition, \array_values($indexes));

        $attributeTypes = self::indexAttributeTypes($deleted, $definition->attributes());

        $this->updateMetadata(
            collection: $definition,
            rollbackOperation: fn () => $this->adapter->createIndex($definition->getId(), $deleted, $attributeTypes),
            shouldRollback: $deletedInSchema,
            operationDescription: "index deletion '{$key}'",
            silentRollback: true
        );

        $this->purgeCommittedCollection($definition->getId());

        $listeners = $this->listens(Event::IndexDelete);
        if ($listeners !== []) {
            $this->dispatch(new Event\Index\Deleted($definition->getId(), $deleted), $listeners);
        }
    }

    /**
     * @param  non-empty-list<Index>  $indexes
     * @return non-empty-list<Index>
     *
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws IndexException
     * @throws LimitException
     * @throws RefusedException When the adapter does not create an index
     * @throws UniqueException
     * @throws Exception
     */
    private function storeIndexes(string $collection, array $indexes): array
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $attributes = $definition->attributes();
        $existing = $definition->indexes();

        $prepared = $this->prepareIndexes($definition, $attributes, $existing, $indexes);

        $created = [];
        try {
            foreach ($prepared as $index) {
                if ($this->createIndexInSchema($definition->getId(), $index, $attributes)) {
                    $created[] = $index->key;
                }
            }
        } catch (Throwable $error) {
            try {
                $this->cleanupIndexes($definition->getId(), $created);
            } catch (Throwable $cleanupError) {
                Console::error('Failed to roll back indexes created before the failure: '.$cleanupError->getMessage());
            }

            throw $error;
        }

        $this->writeIndexList($definition, [...$existing, ...$prepared]);

        $keys = \implode("', '", \array_map(static fn (Index $index): string => $index->key, $prepared));

        $this->updateMetadata(
            collection: $definition,
            rollbackOperation: fn () => $this->cleanupIndexes($definition->getId(), $created),
            shouldRollback: $created !== [],
            operationDescription: "index creation '{$keys}'"
        );

        $this->purgeCommittedCollection($definition->getId());

        $listeners = $this->listens(Event::IndexCreate);
        if ($listeners !== []) {
            foreach ($prepared as $index) {
                $this->dispatch(new Event\Index\Created($definition->getId(), $index), $listeners);
            }
        }

        return $prepared;
    }

    /**
     * Fits each index to its attributes and validates it against the stored indexes and the ones before it.
     *
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $existing
     * @param  non-empty-list<Index>  $indexes
     * @return non-empty-list<Index>
     *
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws IndexException
     * @throws LimitException
     */
    private function prepareIndexes(Collection $definition, array $attributes, array $existing, array $indexes): array
    {
        $keys = [];
        foreach ($existing as $index) {
            $keys[\strtolower($index->key)] = true;
        }

        foreach ($indexes as $index) {
            if ($index->attributes === []) {
                throw new DatabaseException('Missing attributes');
            }

            $key = \strtolower($index->key);
            if (isset($keys[$key])) {
                throw new DuplicateException('Index already exists');
            }
            $keys[$key] = true;
        }

        if ($this->adapter->getCountOfIndexes($definition) + \count($indexes) > $this->adapter->limits()->indexes) {
            throw new LimitException('Index limit reached. Cannot create new index.');
        }

        $prepared = [];
        foreach ($indexes as $index) {
            $index = $this->fitIndexToAttributes($index, $attributes);

            if ($this->validation()->get()) {
                $validator = $this->indexValidator($attributes, [...$existing, ...$prepared]);
                if (! $validator->isValid($index)) {
                    throw new IndexException($validator->getDescription());
                }
            }

            $prepared[] = $index;
        }

        return $prepared;
    }

    /**
     * @param  list<Attribute>  $attributes
     * @return bool True when this call created the index, false when the schema already held it
     *
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws RefusedException When the adapter does not create the index
     * @throws UniqueException When the stored documents violate a unique index
     */
    private function createIndexInSchema(string $collection, Index $index, array $attributes, bool $adopt = true): bool
    {
        if ($adopt && $this->reconcileSchemaOnlyIndex($collection, $index)) {
            return false;
        }

        try {
            $created = $this->adapter->createIndex($collection, $index, self::indexAttributeTypes($index, $attributes));
        } catch (UniqueException $error) {
            throw $error;
        } catch (DuplicateException $error) {
            if (! $adopt) {
                throw $error;
            }

            // The metadata holds no index under this key, so the schema's copy is an orphan of a
            // partial failure: it is kept and the metadata written for it.
            return false;
        }

        if (! $created) {
            throw new RefusedException('Failed to create index');
        }

        return true;
    }

    /**
     * @return bool True when this call dropped the index, false when the schema no longer held it
     *
     * @throws RefusedException When the adapter does not drop the index
     */
    private function deleteIndexFromSchema(string $collection, string $key): bool
    {
        try {
            $deleted = $this->adapter->deleteIndex($collection, $key);
        } catch (NotFoundException) {
            // Already absent from the schema; the metadata is still removed.
            return false;
        }

        if (! $deleted) {
            throw new RefusedException('Failed to delete index');
        }

        return true;
    }

    /**
     * Index attributes by the type of the attribute they index; a dotted path into an object attribute
     * takes the object attribute's type.
     *
     * @param  list<Attribute>  $attributes
     * @return array<string, string>
     */
    private static function indexAttributeTypes(Index $index, array $attributes): array
    {
        $types = [];
        foreach ($index->attributes as $indexed) {
            $base = \explode('.', $indexed, 2)[0];
            foreach ($attributes as $attribute) {
                if ($attribute->key === $base) {
                    $types[$indexed] = $attribute->type->value;
                    break;
                }
            }
        }

        return $types;
    }

    /**
     * @param  list<Index>  $indexes
     */
    private static function indexPosition(array $indexes, string $key): ?int
    {
        foreach ($indexes as $position => $index) {
            if ($index->key === $key) {
                return $position;
            }
        }

        return null;
    }

    /**
     * @param  list<Index>  $indexes
     */
    private function writeIndexList(Collection $definition, array $indexes): void
    {
        $definition->setAttribute(
            self::COLLECTION_INDEXES,
            \array_map(static fn (Index $index): Document => $index->toDocument(), $indexes),
        );
    }

    /**
     * @param  array<string, list<string>>  $removals  The removed attribute keys, by collection
     * @param  ?string  $deleting  The collection being deleted, whose indexes are dropped and none rebuilt
     * @param  list<string>  $keep  Keys of indexes left as they are
     * @param  bool  $store  Whether the index lists are stored here, for a caller whose adapter reads them before it
     *                       writes its definition
     * @param  bool  $retained  Whether the removed columns stay in the engine, so an index another tenant's definition
     *                          lists in a shared table still serves that tenant
     * @return array{array<string, list<Index>>, Closure(?Throwable): void} The index list of each collection, and the
     *                                                                      step that puts back what this call changed
     *
     * @throws DatabaseException When the indexes a failure left changed cannot be restored
     * @throws Throwable
     */
    private function shrinkIndexes(array $removals, ?string $deleting = null, array $keep = [], bool $store = false, bool $retained = false): array
    {
        /** @var array<string, list<Index>> $shrunk */
        $shrunk = [];
        /** @var array<string, array{list<Index>, list<Index>}> $changed */
        $changed = [];
        $restore = function (?Throwable $cause) use (&$changed, $store, $retained): void {
            $failed = [];
            $failure = null;
            foreach (\array_reverse($changed, true) as $collection => [$original, $applied]) {
                try {
                    $this->applyIndexes($collection, $applied, $original, adopt: true, store: $store, retained: $retained);
                } catch (Throwable $error) {
                    $failed[] = $collection;
                    $failure ??= $error;
                }
            }

            if ($failure !== null) {
                $message = "Failed to restore the indexes of '".\implode("', '", $failed)."' (rollback incomplete): ".$failure->getMessage();
                if ($cause !== null) {
                    $message .= ' | Cause: '.$cause->getMessage();
                }

                throw new DatabaseException($message, previous: $cause ?? $failure);
            }
        };

        try {
            foreach ($removals as $collection => $keys) {
                $definition = $this->silent(fn () => $this->getCollection($collection));
                $id = $definition->getId();
                $original = $definition->indexes();
                $shrunk[$id] = $this->withoutAttributes($definition, $original, $keys, $id === $deleting, $keep);
                if ($shrunk[$id] !== $original) {
                    $changed[$id] = [$original, $original];
                    $this->applyIndexes($id, $changed[$id][1], $shrunk[$id], store: $store, retained: $retained);
                }
            }
        } catch (Throwable $error) {
            $restore($error);

            throw $error;
        }

        return [$shrunk, $restore];
    }

    /**
     * @param  list<Index>  $indexes
     * @param  list<string>  $keys
     * @param  list<string>  $keep
     * @return list<Index> The indexes left unchanged are the same instances
     *
     * @throws IndexException
     */
    private function withoutAttributes(Collection $definition, array $indexes, array $keys, bool $deleted, array $keep): array
    {
        $removed = \array_fill_keys(\array_map(\strtolower(...), $keys), true);
        $declared = [];
        foreach ($definition->attributes() as $attribute) {
            $declared[\strtolower($attribute->key)] = $attribute->type;
        }

        $shrunk = $indexes;
        foreach ($indexes as $position => $index) {
            $kept = \array_filter(
                $index->attributes,
                static fn (string $indexed): bool => ! self::isRemoved(\strtolower($indexed), $removed, $declared),
            );
            if (\count($kept) === \count($index->attributes) || \in_array($index->key, $keep, true)) {
                continue;
            }

            $rebuilt = $deleted || $kept === [] || $index->type === IndexType::Unique
                ? null
                : $this->fitIndexToAttributes($index
                    ->withAttributes(\array_values($kept))
                    ->withLengths(\array_values(\array_intersect_key($index->lengths, $kept)))
                    ->withOrders(\array_values(\array_intersect_key($index->orders, $kept))), $definition->attributes());

            if ($rebuilt === null || self::hasIdenticalIndex($shrunk, $rebuilt, $this->adapter->supports(Capability::IndexIdentical))) {
                unset($shrunk[$position]);
            } else {
                $shrunk[$position] = $rebuilt;
            }
        }

        return \array_values($shrunk);
    }

    /**
     * Drops every index before creating any, so a dropped index never takes an engine object its replacement
     * shares. While the columns stay in the engine, the engine object of a key another tenant's definition lists
     * serves that tenant too, so it is neither dropped nor replaced.
     *
     * @param  array<int, Index>  $indexes  The indexes the engine holds, kept current with each change
     * @param  list<Index>  $target
     *
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws RefusedException
     * @throws UniqueException
     */
    private function applyIndexes(string $collection, array &$indexes, array $target, bool $adopt = false, bool $store = false, bool $retained = false): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $shared = $retained ? $this->adapter->getSharedIndexes($collection, $definition->getTenant()) : [];

        foreach ($indexes as $position => $index) {
            if (! \in_array($index, $target, true)) {
                if (! \in_array(\strtolower($index->key), $shared, true)) {
                    $this->deleteIndexFromSchema($collection, $index->key);
                }
                unset($indexes[$position]);
            }
        }

        foreach ($target as $index) {
            if (! \in_array($index, $indexes, true)) {
                if (! \in_array(\strtolower($index->key), $shared, true)) {
                    $this->createIndexInSchema($collection, $index, $definition->attributes(), $adopt);
                }
                $indexes[] = $index;
            }
        }

        if ($store) {
            $this->writeIndexList($definition, $target);
            $this->updateMetadata(
                collection: $definition,
                rollbackOperation: null,
                shouldRollback: false,
                operationDescription: "index list of '{$collection}'"
            );
            $this->purgeCommittedCollection($collection);
        }
    }

    /**
     * @param  array<string, true>  $removed
     * @param  array<string, ColumnType>  $declared
     */
    private static function isRemoved(string $indexed, array $removed, array $declared): bool
    {
        $base = \explode('.', $indexed, 2)[0];

        return match (true) {
            isset($removed[$indexed]) => true,
            isset($declared[$indexed]) => false,
            $base !== $indexed && ($declared[$base] ?? null) === ColumnType::Object => isset($removed[$base]),
            default => false,
        };
    }

    /**
     * @param  array<int, Index>  $indexes
     */
    private static function hasIdenticalIndex(array $indexes, Index $index, bool $comparesLengths): bool
    {
        $orders = static fn (Index $index): array => \array_map(
            static fn (int $position): OrderDirection => $index->orders[$position] ?? OrderDirection::Asc,
            \array_keys($index->attributes),
        );
        $prefixes = static fn (Index $index): array => $comparesLengths ? \array_map(
            static fn (int $position): ?int => empty($index->lengths[$position]) ? null : $index->lengths[$position],
            \array_keys($index->attributes),
        ) : [];

        foreach ($indexes as $other) {
            if (
                $other->key !== $index->key
                && $other->type === $index->type
                && $other->attributes === $index->attributes
                && $orders($other) === $orders($index)
                && $prefixes($other) === $prefixes($index)
            ) {
                return true;
            }
        }

        return false;
    }

    /**
     * A failed rename may follow a prior partial failure whose rename reached the schema while its metadata
     * update and rollback failed. Renaming back and forth again proves the schema holds the index under the
     * new name and completes the rename.
     *
     * @throws DuplicateException|NotFoundException When the round trip fails after the adapter raised one
     * @throws DatabaseException When the round trip fails after any other error, wrapping it
     */
    private function completePriorIndexRename(string $collection, string $old, string $new, Throwable $error): void
    {
        try {
            $completed = $this->adapter->renameIndex($collection, $new, $old)
                && $this->adapter->renameIndex($collection, $old, $new);
        } catch (Throwable) {
            $completed = false;
        }

        if ($completed) {
            return;
        }

        if ($error instanceof DuplicateException || $error instanceof NotFoundException) {
            throw $error;
        }

        throw new DatabaseException("Failed to rename index '{$old}' to '{$new}': ".$error->getMessage(), previous: $error);
    }

    /**
     * An index in the schema but not in this collection's metadata is reused when its
     * definition matches the request, and dropped to be recreated otherwise. Under shared
     * tables it serves another tenant's collection, so a mismatch is refused instead.
     *
     * @return bool True when the existing index is reused
     *
     * @throws DuplicateException
     */
    private function reconcileSchemaOnlyIndex(string $collection, Index $index): bool
    {
        if (! $this->adapter->supports(Capability::SchemaIntrospection)
            || ($this->hasSharedTables() && $this->isMigrating())) {
            return false;
        }

        $id = \strtolower($this->adapter->filter($index->key));
        foreach ($this->adapter->limits()->internalIndexKeys as $internal) {
            if (\strtolower($this->adapter->filter($internal)) === $id) {
                return false;
            }
        }

        foreach ($this->getSchemaIndexes($collection) as $schemaIndex) {
            if (\strtolower($schemaIndex->name) !== $id) {
                continue;
            }

            if ($this->schemaIndexMatches($schemaIndex, $index)) {
                return true;
            }

            if ($this->hasSharedTables()) {
                throw new DuplicateException('Index exists in the shared table with another definition');
            }

            try {
                $this->adapter->deleteIndex($collection, $index->key);
            } catch (NotFoundException) {
                // Already absent from the schema
            }

            return false;
        }

        return false;
    }

    private function schemaIndexMatches(Schema\Index $schemaIndex, Index $index): bool
    {
        $columns = \array_map(\strtolower(...), $schemaIndex->columns);
        $lengths = $schemaIndex->lengths;

        if ($this->hasSharedTables() && ($columns[0] ?? '') === Storage::TENANT) {
            \array_shift($columns);
            \array_shift($lengths);
        }

        if (\count($columns) !== \count($index->attributes)) {
            return false;
        }

        foreach ($index->attributes as $position => $attribute) {
            if ($columns[$position] === '') {
                continue;
            }
            if ($columns[$position] !== \strtolower($this->adapter->filter(Storage::column($attribute)))) {
                return false;
            }
            $length = $lengths[$position] ?? null;
            if ($length !== null && $length !== ($index->lengths[$position] ?? 0)) {
                return false;
            }
        }

        return $schemaIndex->type === $this->adapter->getSchemaIndexType($index->type);
    }

    /**
     * Drops indexes created in the adapter whose metadata could not be stored.
     *
     * @param  list<string>  $keys
     *
     * @throws DatabaseException If a cleanup fails after all retries
     */
    private function cleanupIndexes(string $collection, array $keys, int $maxAttempts = 3): void
    {
        $failure = null;
        foreach ($keys as $key) {
            try {
                $this->cleanup(
                    fn () => $this->adapter->deleteIndex($collection, $key),
                    'index',
                    $key,
                    $maxAttempts
                );
            } catch (Throwable $error) {
                $failure ??= $error;
            }
        }

        if ($failure !== null) {
            throw $failure;
        }
    }
}
