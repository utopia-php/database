<?php

namespace Utopia\Database\Trait;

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
use Utopia\Database\Index\Change;
use Utopia\Database\Schema;
use Utopia\Database\Storage;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;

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
                if (! $validator->isValid($index) || ! $validator->checkRelationshipIndexes($index)) {
                    throw new IndexException($validator->getDescription());
                }
            }

            $prepared[] = $index;
        }

        return $prepared;
    }

    /**
     * An index the schema already holds is adopted as an orphan of a partial failure, unless $adopt is false.
     *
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
     * @param  list<string>  $keys
     *
     * @throws DatabaseException
     */
    private function orderIndexes(string $collection, array $keys): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $indexes = $definition->indexes();
        $positions = \array_flip($keys);

        $ordered = $indexes;
        \usort($ordered, static fn (Index $left, Index $right): int => ($positions[$left->key] ?? \PHP_INT_MAX) <=> ($positions[$right->key] ?? \PHP_INT_MAX));
        if ($ordered === $indexes) {
            return;
        }

        $this->writeIndexList($definition, $ordered);
        $this->updateMetadata(
            collection: $definition,
            rollbackOperation: null,
            shouldRollback: false,
            operationDescription: "index order of '{$definition->getId()}'"
        );

        $this->purgeCommittedCollection($definition->getId());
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
     * The indexes that lose the columns of $removals, by collection id, walked in their stored order. Each is
     * rebuilt in place without them, and deleted instead when it is left on no attribute, when it is on
     * $deleting, or when it is left identical to another index of its collection as the list then stands.
     * A removed object attribute also leaves every dotted path into it that is not itself an attribute.
     *
     * @param  array<string, list<string>>  $removals
     * @return list<Change>
     *
     * @throws DatabaseException
     * @throws IndexException
     * @throws NotFoundException
     */
    private function indexChanges(array $removals, ?string $deleting = null): array
    {
        $changes = [];
        foreach ($removals as $collection => $keys) {
            $definition = $this->silent(fn () => $this->getCollection($collection));
            $id = $definition->getId();

            $declared = [];
            $objects = [];
            foreach ($definition->attributes() as $attribute) {
                $declared[$attribute->key] = true;
                if ($attribute->type === ColumnType::Object && \in_array($attribute->key, $keys, true)) {
                    $objects[] = $attribute->key;
                }
            }

            $indexes = $definition->indexes();
            $current = $indexes;
            foreach ($indexes as $position => $index) {
                $removed = [];
                foreach ($index->attributes as $at => $indexed) {
                    if (self::removesIndexed($indexed, $keys, $objects, $declared)) {
                        $removed[] = $at;
                    }
                }

                if ($removed === []) {
                    continue;
                }

                $pruned = self::withoutPositions($index, $removed);
                $rebuilt = $id === $deleting || $pruned === null || self::hasIdenticalIndex($current, $pruned)
                    ? null
                    : $pruned;

                if ($rebuilt === null) {
                    unset($current[$position]);
                } else {
                    $current[$position] = $rebuilt;
                }

                $changes[] = new Change($id, $index, $rebuilt);
            }
        }

        return $changes;
    }

    /**
     * Applies $changes through deleteIndex() and createIndex(), each rebuilt index put back at its position.
     * A rebuilt index is never adopted from the schema, so any duplicate the engine reports fails the call.
     * On failure everything applied is put back before the error is rethrown.
     *
     * @param  list<Change>  $changes
     * @return list<callable(): mixed> The steps that put back what was applied
     *
     * @throws Throwable
     */
    private function shrinkIndexes(array $changes): array
    {
        /** @var array<string, list<string>> $order */
        $order = [];
        /** @var list<Change> $deleted */
        $deleted = [];
        /** @var list<Change> $rebuilt */
        $rebuilt = [];

        try {
            foreach ($changes as $change) {
                $order[$change->collection] ??= self::indexKeys($this->silent(fn () => $this->getCollection($change->collection))->indexes());

                $this->silent(fn () => $this->deleteIndex($change->collection, $change->index->key));
                $deleted[] = $change;

                $index = $change->rebuilt;
                if ($index !== null) {
                    $this->silent(fn () => $this->skipValidation(fn () => $this->storeIndexes($change->collection, [$index], adopt: false)));
                    $rebuilt[] = $change;
                }
            }

            foreach (self::changedCollections($rebuilt) as $collection) {
                $this->silent(fn () => $this->orderIndexes($collection, $order[$collection] ?? []));
            }
        } catch (Throwable $error) {
            self::bestEffort($this->indexRestores($deleted, $rebuilt, $order));

            throw $error;
        }

        return $this->indexRestores($deleted, $rebuilt, $order);
    }

    /**
     * The steps that put back what shrinkIndexes() applied: the rebuilt indexes are deleted before the originals
     * are created again under their keys and put back in their $order.
     *
     * @param  list<Change>  $deleted
     * @param  list<Change>  $rebuilt
     * @param  array<string, list<string>>  $order
     * @return list<callable(): mixed>
     */
    private function indexRestores(array $deleted, array $rebuilt, array $order): array
    {
        $restores = [];
        foreach ($rebuilt as $change) {
            $restores[] = fn () => $this->silent(fn () => $this->deleteIndex($change->collection, $change->index->key));
        }

        foreach ($deleted as $change) {
            $restores[] = fn () => $this->silent(fn () => $this->skipValidation(fn () => $this->createIndex($change->collection, $change->index)));
        }

        foreach (self::changedCollections($deleted) as $collection) {
            $restores[] = fn () => $this->silent(fn () => $this->orderIndexes($collection, $order[$collection] ?? []));
        }

        return $restores;
    }

    /**
     * @param  list<Change>  $changes
     * @return list<string>
     */
    private static function changedCollections(array $changes): array
    {
        return \array_values(\array_unique(\array_map(static fn (Change $change): string => $change->collection, $changes)));
    }

    /**
     * @param  list<string>  $keys
     * @param  list<string>  $objects
     * @param  array<string, true>  $declared
     */
    private static function removesIndexed(string $indexed, array $keys, array $objects, array $declared): bool
    {
        if (\in_array($indexed, $keys, true)) {
            return true;
        }

        if (isset($declared[$indexed])) {
            return false;
        }

        foreach ($objects as $object) {
            if (\str_starts_with($indexed, $object.'.')) {
                return true;
            }
        }

        return false;
    }

    /**
     * The index without the attributes at $positions, with the lengths and orders at them; null when none is left.
     *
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
     * Whether another index has the same type, attributes and orders, a missing or null order read as ascending.
     *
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
     * @param  list<Index>  $indexes
     * @return list<string>
     */
    private static function indexKeys(array $indexes): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $indexes);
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
