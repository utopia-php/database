<?php

namespace Tests\E2E\Adapter\Scopes\Relationships;

use PHPUnit\Framework\Attributes\DataProvider;
use Throwable;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Id;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

trait IndexingTests
{
    /**
     * @return array<string, array{RelationshipType, bool, RelationshipSide, bool}>
     */
    public static function indexingRelationshipSides(): array
    {
        return [
            'manyToMany parent' => [RelationshipType::ManyToMany, true, RelationshipSide::Parent, false],
            'manyToMany child' => [RelationshipType::ManyToMany, true, RelationshipSide::Child, false],
            'oneToMany parent' => [RelationshipType::OneToMany, true, RelationshipSide::Parent, false],
            'oneToMany child' => [RelationshipType::OneToMany, true, RelationshipSide::Child, true],
            'manyToOne parent' => [RelationshipType::ManyToOne, false, RelationshipSide::Parent, true],
            'manyToOne child' => [RelationshipType::ManyToOne, true, RelationshipSide::Child, false],
            'oneWay oneToOne parent' => [RelationshipType::OneToOne, false, RelationshipSide::Parent, true],
            'oneWay oneToOne child' => [RelationshipType::OneToOne, false, RelationshipSide::Child, false],
            'twoWay oneToOne child' => [RelationshipType::OneToOne, true, RelationshipSide::Child, true],
        ];
    }

    #[DataProvider('indexingRelationshipSides')]
    public function testIndexOnARelationshipSideNeedsAStoredValue(RelationshipType $type, bool $twoWay, RelationshipSide $side, bool $stores): void
    {
        $database = $this->getDatabase();
        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = $this->createIndexingCollection($database, 'ixOwners_');
        $children = $this->createIndexingCollection($database, 'ixItems_');

        try {
            $database->createRelationship($parents, match ($type) {
                RelationshipType::OneToOne => Relationship::oneToOne($children, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
                RelationshipType::OneToMany => Relationship::oneToMany($children, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
                RelationshipType::ManyToOne => Relationship::manyToOne($children, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
                RelationshipType::ManyToMany => Relationship::manyToMany($children, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
            });

            [$collection, $key] = $side === RelationshipSide::Parent ? [$parents, 'linked'] : [$children, 'linkedBy'];
            $index = Index::key(key: 'by_link', attributes: [$key, 'name']);

            if ($stores) {
                $database->createIndex($collection, $index);
                $this->assertSame([$key, 'name'], $this->findIndexingIndex($database, $collection, 'by_link')?->attributes, 'An index on a relationship side that stores a value must be created');

                return;
            }

            $error = $this->captureIndexingError(static fn () => $database->createIndex($collection, $index));

            $this->assertInstanceOf(IndexException::class, $error, 'An index on a relationship side that stores no value must be refused as an Index error');
            $this->assertSame('Index attribute "'.$key.'" is a relationship that stores no value on this collection', $error->getMessage());
            $this->assertNull($this->findIndexingIndex($database, $collection, 'by_link'), 'A refused index must leave no metadata behind');
        } finally {
            $this->dropIndexingCollections($database, $parents, $children);
        }
    }

    public function testUniqueIndexOverTwoRelationshipsRefusesADuplicatePair(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $lines = $this->createIndexingCollection($database, 'ixLines_');
        $carts = $this->createIndexingCollection($database, 'ixCarts_');
        $goods = $this->createIndexingCollection($database, 'ixGoods_');

        try {
            $database->createRelationship($lines, Relationship::manyToOne($carts, key: 'cart', twoWayKey: 'cartLines'));
            $database->createRelationship($lines, Relationship::manyToOne($goods, key: 'product', twoWayKey: 'productLines'));
            $database->createIndex($lines, Index::unique(key: 'cart_product', attributes: ['cart', 'product']));

            foreach (['k1', 'k2'] as $id) {
                $database->createDocument($carts, new Document(['$id' => $id, 'name' => $id]));
            }
            foreach (['p1', 'p2'] as $id) {
                $database->createDocument($goods, new Document(['$id' => $id, 'name' => $id]));
            }

            $database->createDocument($lines, new Document(['$id' => 'l1', 'name' => 'first', 'cart' => 'k1', 'product' => 'p1']));
            $database->createDocument($lines, new Document(['$id' => 'l2', 'name' => 'second', 'cart' => 'k1', 'product' => 'p2']));
            $database->createDocument($lines, new Document(['$id' => 'l3', 'name' => 'third', 'cart' => 'k2', 'product' => 'p1']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($lines, new Document(['$id' => 'l4', 'name' => 'fourth', 'cart' => 'k1', 'product' => 'p1']))),
                'A unique index over two relationships must refuse a second document with the same pair',
            );
            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->updateDocument($lines, 'l2', new Document(['product' => 'p1']))),
                'A unique index over two relationships must refuse an update into an existing pair',
            );
            $this->assertSame('p2', $this->indexingRelatedId($database->getDocument($lines, 'l2')->getAttribute('product')));
        } finally {
            $this->dropIndexingCollections($database, $lines, $carts, $goods);
        }
    }

    public function testUniqueIndexOverARelationshipAndAStringRefusesADuplicate(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::unique(key: 'author_name', attributes: ['author', 'name']));

            $database->createDocument($books, new Document(['$id' => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document(['$id' => 'b2', 'name' => 'Dune', 'author' => 'a2']));
            $database->createDocument($books, new Document(['$id' => 'b3', 'name' => 'Emma', 'author' => 'a1']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document(['$id' => 'b4', 'name' => 'Dune', 'author' => 'a1']))),
                'A unique index over a relationship and a string must refuse a duplicate of both',
            );
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testDeletingARelationshipPrunesItsKeyFromIndexes(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
            $database->createIndex($books, Index::unique(key: 'name_author', attributes: ['name', 'author'], lengths: [32], orders: [OrderDirection::Asc, OrderDirection::Desc]));

            $database->createDocument($books, new Document(['$id' => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document(['$id' => 'b2', 'name' => 'Emma', 'author' => 'a2']));

            $database->deleteRelationship($books, 'author');

            $this->assertNotContains('author', $this->indexingAttributeKeys($database, $books));
            $this->assertSame(['name_author'], $this->indexingIndexKeys($database, $books), 'Indexes left empty by the prune must be deleted, the composite kept');

            $rebuilt = $this->findIndexingIndex($database, $books, 'name_author');
            $this->assertNotNull($rebuilt);
            $this->assertSame(IndexType::Unique, $rebuilt->type);
            $this->assertSame(['name'], $rebuilt->attributes);
            $this->assertSame([32], $rebuilt->lengths);
            $this->assertSame([OrderDirection::Asc], $rebuilt->orders);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document(['$id' => 'b3', 'name' => 'Dune']))),
                'The composite rebuilt without the relationship must enforce uniqueness of the attributes left',
            );
            $database->createDocument($books, new Document(['$id' => 'b4', 'name' => 'Frank']));

            $database->createIndex($books, Index::key(key: 'by_author', attributes: ['name'], orders: [OrderDirection::Desc]));
            $this->assertSame(['by_author', 'name_author'], $this->indexingIndexKeys($database, $books), 'The key of an index deleted by the prune must be reusable');
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testAPrunedIndexIdenticalToAnotherIsDeleted(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Asc]));
            $database->createIndex($books, Index::key(key: 'author_name', attributes: ['author', 'name'], orders: [OrderDirection::Desc, OrderDirection::Asc]));

            $database->deleteRelationship($books, 'author');

            $this->assertSame(['by_name'], $this->indexingIndexKeys($database, $books), 'A pruned index identical to another must be deleted, not rebuilt');
            $this->assertSame(['name'], $this->findIndexingIndex($database, $books, 'by_name')?->attributes);

            $database->createIndex($books, Index::key(key: 'author_name', attributes: ['name'], orders: [OrderDirection::Desc]));
            $this->assertSame(['author_name', 'by_name'], $this->indexingIndexKeys($database, $books), 'The key of an index deleted as identical must be reusable');
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testDeletingATwoWayOneToOnePrunesBothCollections(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$owners, $partners] = $this->createIndexingPartnership($database);

        try {
            $database->deleteRelationship($owners, 'partner');

            $this->assertNotContains('partner', $this->indexingAttributeKeys($database, $owners));
            $this->assertNotContains('owner', $this->indexingAttributeKeys($database, $partners));
            $this->assertSame(['partner_name'], $this->indexingIndexKeys($database, $owners));
            $this->assertSame(['owner_name'], $this->indexingIndexKeys($database, $partners));
            $this->assertSame(['name'], $this->findIndexingIndex($database, $owners, 'partner_name')?->attributes);
            $this->assertSame(['name'], $this->findIndexingIndex($database, $partners, 'owner_name')?->attributes);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($owners, new Document(['$id' => 'o3', 'name' => 'alpha']))),
                'The parent composite rebuilt without the relationship must still be unique',
            );
            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($partners, new Document(['$id' => 'c3', 'name' => 'alpha']))),
                'The child composite rebuilt without the relationship must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $owners, $partners);
        }
    }

    public function testARelationshipDeleteRefusedByAShrunkUniqueIndexKeepsEverything(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::unique(key: 'name_author', attributes: ['name', 'author']));

            $database->createDocument($books, new Document(['$id' => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document(['$id' => 'b2', 'name' => 'Dune', 'author' => 'a2']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->deleteRelationship($books, 'author')),
                'Deleting a relationship whose pruned unique index the data violates must be refused as a Duplicate',
            );

            $this->assertContains('author', $this->indexingAttributeKeys($database, $books));
            $this->assertContains('_index_author', $this->indexingIndexKeys($database, $books));
            $this->assertSame(['name', 'author'], $this->findIndexingIndex($database, $books, 'name_author')?->attributes, 'A refused delete must leave the original index metadata');
            $this->assertSame('a1', $this->indexingRelatedId($database->getDocument($books, 'b1')->getAttribute('author')));
            $this->assertSame('a2', $this->indexingRelatedId($database->getDocument($books, 'b2')->getAttribute('author')));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document(['$id' => 'b3', 'name' => 'Dune', 'author' => 'a1']))),
                'A refused delete must leave the original unique index enforced',
            );
            $database->createDocument($books, new Document(['$id' => 'b4', 'name' => 'Dune', 'author' => 'a3']));
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testRenamingARelationshipKeyRenamesItInIndexes(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::unique(key: 'name_author', attributes: ['name', 'author'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
            $database->createDocument($books, new Document(['$id' => 'b1', 'name' => 'Dune', 'author' => 'a1']));

            $database->updateRelationship($books, 'author', new Update(key: 'writer'));

            $renamed = $this->findIndexingIndex($database, $books, 'name_author');
            $this->assertNotNull($renamed);
            $this->assertSame(['name', 'writer'], $renamed->attributes);
            $this->assertSame([OrderDirection::Asc, OrderDirection::Desc], $renamed->orders);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document(['$id' => 'b2', 'name' => 'Dune', 'writer' => 'a1']))),
                'A unique index must still refuse a duplicate after its relationship key is renamed',
            );
            $database->createDocument($books, new Document(['$id' => 'b3', 'name' => 'Dune', 'writer' => 'a2']));
            $this->assertSame('a2', $this->indexingRelatedId($database->getDocument($books, 'b3')->getAttribute('writer')));
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testRenamingARelationshipTwoWayKeyRenamesItInIndexes(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authors = $this->createIndexingCollection($database, 'ixWriters_');
        $books = $this->createIndexingCollection($database, 'ixNovels_');

        try {
            $database->createRelationship($authors, Relationship::oneToMany($books, key: 'books', twoWay: true, twoWayKey: 'author'));
            $database->createIndex($books, Index::unique(key: 'author_name', attributes: ['author', 'name']));

            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document(['$id' => $id, 'name' => $id]));
            }
            $database->createDocument($books, new Document(['$id' => 'b1', 'name' => 'Dune', 'author' => 'a1']));

            $database->updateRelationship($authors, 'books', new Update(twoWayKey: 'writer'));

            $this->assertSame(['writer', 'name'], $this->findIndexingIndex($database, $books, 'author_name')?->attributes, 'Renaming the twoWayKey from the parent must rename it in the child index');

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document(['$id' => 'b2', 'name' => 'Dune', 'writer' => 'a1']))),
                'A unique index must still refuse a duplicate after its relationship twoWayKey is renamed',
            );
            $database->createDocument($books, new Document(['$id' => 'b3', 'name' => 'Dune', 'writer' => 'a2']));
            $this->assertSame('a2', $this->indexingRelatedId($database->getDocument($books, 'b3')->getAttribute('writer')));
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testDeletingTheOwningCollectionPrunesTheRelatedCollection(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$owners, $partners] = $this->createIndexingPartnership($database);

        try {
            $database->createDocument($partners, new Document(['$id' => 'c2', 'name' => 'beta']));
            $database->createDocument($owners, new Document(['$id' => 'o2', 'name' => 'alpha', 'partner' => 'c2']));

            $database->deleteCollection($owners);

            $this->assertNull($database->findCollection($owners), 'The owning collection must be deleted even when its own pruned index would be violated');
            $this->assertNotContains('owner', $this->indexingAttributeKeys($database, $partners));
            $this->assertSame(['owner_name'], $this->indexingIndexKeys($database, $partners));
            $this->assertSame(['name'], $this->findIndexingIndex($database, $partners, 'owner_name')?->attributes);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($partners, new Document(['$id' => 'c3', 'name' => 'alpha']))),
                'The surviving collection composite rebuilt without the relationship must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $owners, $partners);
        }
    }

    private function supportsIndexingRelationships(Database $database): bool
    {
        return $database->getAdapter()->hasFeature(Feature\Relationships::class)
            && $database->getAdapter()->supports(Capability::IndexUnique);
    }

    private function createIndexingCollection(Database $database, string $prefix): string
    {
        $id = $prefix.Id::unique();

        $database->createCollection(Collection::create(
            id: $id,
            attributes: [Attribute::string(key: 'name', size: 64)],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            documentSecurity: false,
        ));

        return $id;
    }

    /**
     * @return array{string, string}
     */
    private function createIndexingLibrary(Database $database): array
    {
        $books = $this->createIndexingCollection($database, 'ixBooks_');
        $authors = $this->createIndexingCollection($database, 'ixAuthors_');

        $database->createRelationship($books, Relationship::manyToOne($authors, key: 'author', twoWayKey: 'books'));

        foreach (['a1', 'a2', 'a3'] as $id) {
            $database->createDocument($authors, new Document(['$id' => $id, 'name' => $id]));
        }

        return [$books, $authors];
    }

    /**
     * @return array{string, string}
     */
    private function createIndexingPartnership(Database $database): array
    {
        $owners = $this->createIndexingCollection($database, 'ixHolders_');
        $partners = $this->createIndexingCollection($database, 'ixPartners_');

        $database->createRelationship($owners, Relationship::oneToOne($partners, key: 'partner', twoWay: true, twoWayKey: 'owner'));
        $database->createIndex($owners, Index::unique(key: 'partner_name', attributes: ['partner', 'name']));
        $database->createIndex($partners, Index::unique(key: 'owner_name', attributes: ['owner', 'name']));

        $database->createDocument($partners, new Document(['$id' => 'c1', 'name' => 'alpha']));
        $database->createDocument($owners, new Document(['$id' => 'o1', 'name' => 'alpha', 'partner' => 'c1']));

        return [$owners, $partners];
    }

    private function dropIndexingCollections(Database $database, string ...$collections): void
    {
        foreach ($collections as $collection) {
            if ($database->findCollection($collection) !== null) {
                $database->deleteCollection($collection);
            }
        }
    }

    private function findIndexingIndex(Database $database, string $collection, string $key): ?Index
    {
        foreach ($database->getCollection($collection)->indexes() as $index) {
            if ($index->key === $key) {
                return $index;
            }
        }

        return null;
    }

    /**
     * @return list<string>
     */
    private function indexingIndexKeys(Database $database, string $collection): array
    {
        $keys = \array_map(static fn (Index $index): string => $index->key, $database->getCollection($collection)->indexes());
        \sort($keys);

        return $keys;
    }

    /**
     * @return list<string>
     */
    private function indexingAttributeKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection($collection)->attributes());
    }

    private function indexingRelatedId(mixed $value): ?string
    {
        if ($value instanceof Document) {
            return $value->isEmpty() ? null : $value->getId();
        }

        return \is_string($value) && $value !== '' ? $value : null;
    }

    private function captureIndexingError(callable $callback): ?Throwable
    {
        try {
            $callback();
        } catch (Throwable $error) {
            return $error;
        }

        return null;
    }
}
