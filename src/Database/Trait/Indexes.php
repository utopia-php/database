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
use Utopia\Database\Index\Shrink;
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
    private function storeIndexes(string $collection, array $indexes, bool $adopt = true): array
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $attributes = $definition->attributes();
        $existing = $definition->indexes();

        $prepared = $this->prepareIndexes($definition, $attributes, $existing, $indexes);

        $created = [];
        try {
            foreach ($prepared as $index) {
                if ($this->createIndexInSchema($definition->getId(), $index, $attributes, $adopt)) {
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
     * @param  array<string, list<string>>  $removals
     * @return list<Shrink>
     *
     * @throws DatabaseException
     * @throws IndexException
     * @throws NotFoundException
     */
    private function indexChanges(array $removals, ?string $deleting = null): array
    {
        $shrinks = [];
        foreach ($removals as $collection => $keys) {
            $definition = $this->silent(fn () => $this->getCollection($collection));
            $id = $definition->getId();

            $removed = \array_fill_keys(\array_map(\strtolower(...), $keys), true);
            $dangling = $id !== $deleting && $this->adapter->supports(Capability::DefinedAttributes);
            $declared = [];
            foreach ([...self::internalAttributesFor(true), ...$definition->attributes()] as $attribute) {
                $declared[\strtolower($attribute->key)] = $attribute->type;
            }

            $indexes = $definition->indexes();
            $current = $indexes;
            foreach ($indexes as $position => $index) {
                $positions = [];
                foreach ($index->attributes as $offset => $indexed) {
                    if (self::isRemoved(\strtolower($indexed), $removed, $declared, $dangling)) {
                        $positions[] = $offset;
                    }
                }

                if ($positions === []) {
                    continue;
                }

                $pruned = $index->type === IndexType::Unique ? null : self::withoutPositions($index, $positions);
                if ($pruned !== null) {
                    $pruned = $this->fitIndexToAttributes($pruned, $definition->attributes());
                }
                $rebuilt = $id === $deleting || $pruned === null || self::hasIdenticalIndex($current, $pruned)
                    ? null
                    : $pruned;

                if ($rebuilt === null) {
                    unset($current[$position]);
                } else {
                    $current[$position] = $rebuilt;
                }

                $shrinks[] = new Shrink($id, $index, $rebuilt);
            }
        }

        return $shrinks;
    }

    /**
     * @param  array<string, list<string>>  $removals
     * @param  list<string>  $keep  Keys of indexes left as they are
     * @return Closure(?Throwable): void
     *
     * @throws Throwable
     */
    private function shrinkIndexes(array $removals, ?string $deleting = null, array $keep = []): Closure
    {
        return $this->applyShrinks(\array_values(\array_filter(
            $this->indexChanges($removals, $deleting),
            static fn (Shrink $shrink): bool => ! \in_array($shrink->index->key, $keep, true),
        )), 'index shrink');
    }

    /**
     * @param  list<Shrink>  $shrinks
     * @return Closure(?Throwable): void Puts back what was applied
     *
     * @throws DatabaseException When an index the failure left changed cannot be restored
     * @throws Throwable
     */
    private function applyShrinks(array $shrinks, string $operation): Closure
    {
        /** @var array<string, list<Shrink>> $grouped */
        $grouped = [];
        foreach ($shrinks as $shrink) {
            $grouped[$shrink->collection][] = $shrink;
        }

        /** @var list<Shrink> $dropped */
        $dropped = [];
        /** @var list<Shrink> $rebuilt */
        $rebuilt = [];
        /** @var array<string, list<Index>> $indexes */
        $indexes = [];
        /** @var array<string, list<Attribute>> $attributes */
        $attributes = [];
        $pending = null;
        $original = [];
        /** @var array<string, Shrink> $applied */
        $applied = [];

        try {
            foreach ($grouped as $collection => $group) {
                $pending = $this->silent(fn () => $this->getCollection($collection));
                $attributes[$collection] = $pending->attributes();
                $original = $pending->indexes();
                $applied = [];

                foreach ($group as $shrink) {
                    if ($this->deleteIndexFromSchema($collection, $shrink->index->key)) {
                        $dropped[] = $shrink;
                    }
                    $applied[$shrink->index->key] = new Shrink($collection, $shrink->index, null);

                    if ($shrink->rebuilt !== null) {
                        $this->createIndexInSchema($collection, $shrink->rebuilt, $attributes[$collection], adopt: false);
                        $rebuilt[] = $shrink;
                        $applied[$shrink->index->key] = $shrink;
                    }
                }

                $indexes[$collection] = $original;
                $this->storeIndexList($pending, self::shrunkIndexes($original, $group));
                $pending = null;
            }
        } catch (Throwable $error) {
            if ($pending !== null) {
                $indexes[$pending->getId()] = $original;
                $this->storeAppliedIndexList($pending, self::shrunkIndexes($original, \array_values($applied)));
            }

            $this->restoreIndexes($operation, $shrinks, $dropped, $rebuilt, $indexes, $attributes, $error);

            throw $error;
        }

        return fn (?Throwable $cause) => $this->restoreIndexes($operation, $shrinks, $dropped, $rebuilt, $indexes, $attributes, $cause);
    }

    /**
     * @param  list<Shrink>  $shrinks
     * @param  list<Shrink>  $dropped
     * @param  list<Shrink>  $rebuilt
     * @param  array<string, list<Index>>  $indexes
     * @param  array<string, list<Attribute>>  $attributes
     *
     * @throws DatabaseException When an index cannot be restored, with $cause as its previous error
     */
    private function restoreIndexes(string $operation, array $shrinks, array $dropped, array $rebuilt, array $indexes, array $attributes, ?Throwable $cause): void
    {
        /** @var array<string, array<string, true>> $failed */
        $failed = [];
        $failure = null;

        foreach ($rebuilt as $shrink) {
            try {
                $this->deleteIndexFromSchema($shrink->collection, $shrink->index->key);
            } catch (Throwable $error) {
                $failed[$shrink->collection][$shrink->index->key] = true;
                $failure ??= $error;
            }
        }

        foreach ($dropped as $shrink) {
            if (isset($failed[$shrink->collection][$shrink->index->key])) {
                continue;
            }

            try {
                $this->createIndexInSchema($shrink->collection, $shrink->index, $attributes[$shrink->collection] ?? []);
            } catch (Throwable $error) {
                $failed[$shrink->collection][$shrink->index->key] = true;
                $failure ??= $error;
            }
        }

        foreach ($indexes as $collection => $original) {
            try {
                $this->storeIndexList($this->silent(fn () => $this->getCollection($collection)), $original);
            } catch (Throwable $error) {
                foreach ($shrinks as $shrink) {
                    if ($shrink->collection === $collection) {
                        $failed[$collection][$shrink->index->key] = true;
                    }
                }
                $failure ??= $error;
            }
        }

        if ($failure === null) {
            return;
        }

        $names = [];
        foreach ($failed as $collection => $keys) {
            foreach (\array_keys($keys) as $key) {
                $names[] = "'{$key}' on '{$collection}'";
            }
        }

        $message = 'Failed to restore index '.\implode(', ', $names)." after {$operation} (rollback incomplete): ".$failure->getMessage();
        Console::error($message);

        throw new DatabaseException($message, previous: $cause ?? $failure);
    }

    /**
     * @param  list<Index>  $indexes
     *
     * @throws DatabaseException
     */
    private function storeIndexList(Collection $definition, array $indexes): void
    {
        $this->writeIndexList($definition, $indexes);
        $this->updateMetadata(
            collection: $definition,
            rollbackOperation: null,
            shouldRollback: false,
            operationDescription: "index list of '{$definition->getId()}'"
        );

        $this->purgeCommittedCollection($definition->getId());
    }

    /**
     * Adapters that resolve an engine object through the stored definition, such as the FTS5 table of a SQLite
     * fulltext index, must read the indexes as the engine holds them while a failed shrink is put back.
     *
     * @param  list<Index>  $indexes
     */
    private function storeAppliedIndexList(Collection $definition, array $indexes): void
    {
        try {
            $this->storeIndexList($definition, $indexes);
        } catch (Throwable $error) {
            Console::error("Failed to store the applied index list of '{$definition->getId()}' before restoring it: ".$error->getMessage());
        }
    }

    /**
     * @param  list<Index>  $indexes
     * @param  list<Shrink>  $shrinks
     * @return list<Index>
     */
    private static function shrunkIndexes(array $indexes, array $shrinks): array
    {
        $rebuilt = [];
        foreach ($shrinks as $shrink) {
            $rebuilt[$shrink->index->key] = $shrink->rebuilt;
        }

        $shrunk = [];
        foreach ($indexes as $index) {
            if (! \array_key_exists($index->key, $rebuilt)) {
                $shrunk[] = $index;
            } elseif ($rebuilt[$index->key] !== null) {
                $shrunk[] = $rebuilt[$index->key];
            }
        }

        return $shrunk;
    }

    /**
     * @param  array<string, true>  $removed
     * @param  array<string, ColumnType>  $declared
     */
    private static function isRemoved(string $indexed, array $removed, array $declared, bool $dangling): bool
    {
        if (isset($removed[$indexed])) {
            return true;
        }

        if (isset($declared[$indexed])) {
            return false;
        }

        $base = \explode('.', $indexed, 2)[0];
        if ($base !== $indexed && ($declared[$base] ?? null) === ColumnType::Object) {
            return isset($removed[$base]);
        }

        return $dangling;
    }

    /**
     * @param  list<int>  $positions  In ascending order
     *
     * @throws IndexException
     */
    private static function withoutPositions(Index $index, array $positions): ?Index
    {
        $attributes = $index->attributes;
        $lengths = $index->lengths;
        $orders = $index->orders;

        foreach (\array_reverse($positions) as $position) {
            \array_splice($attributes, $position, 1);
            if ($position < \count($lengths)) {
                \array_splice($lengths, $position, 1);
            }
            if ($position < \count($orders)) {
                \array_splice($orders, $position, 1);
            }
        }

        if ($attributes === []) {
            return null;
        }

        return $index
            ->withAttributes($attributes)
            ->withLengths($lengths)
            ->withOrders($orders);
    }

    /**
     * @param  array<int, Index>  $indexes
     */
    private static function hasIdenticalIndex(array $indexes, Index $index): bool
    {
        $orders = self::indexOrders($index);
        foreach ($indexes as $other) {
            if (
                $other->key !== $index->key
                && $other->type === $index->type
                && $other->attributes === $index->attributes
                && self::indexOrders($other) === $orders
            ) {
                return true;
            }
        }

        return false;
    }

    /**
     * @return list<OrderDirection>
     */
    private static function indexOrders(Index $index): array
    {
        return \array_map(
            static fn (int $position): OrderDirection => $index->orders[$position] ?? OrderDirection::Asc,
            \array_keys($index->attributes),
        );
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
