<?php

namespace Tests\E2E\Adapter\Scopes\Relationships;

use LogicException;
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
                $database->createDocument($carts, new Document([Document::ID => $id, 'name' => $id]));
            }
            foreach (['p1', 'p2'] as $id) {
                $database->createDocument($goods, new Document([Document::ID => $id, 'name' => $id]));
            }

            $database->createDocument($lines, new Document([Document::ID => 'l1', 'name' => 'first', 'cart' => 'k1', 'product' => 'p1']));
            $database->createDocument($lines, new Document([Document::ID => 'l2', 'name' => 'second', 'cart' => 'k1', 'product' => 'p2']));
            $database->createDocument($lines, new Document([Document::ID => 'l3', 'name' => 'third', 'cart' => 'k2', 'product' => 'p1']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($lines, new Document([Document::ID => 'l4', 'name' => 'fourth', 'cart' => 'k1', 'product' => 'p1']))),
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

            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'author' => 'a2']));
            $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Emma', 'author' => 'a1']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b4', 'name' => 'Dune', 'author' => 'a1']))),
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

            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Emma', 'author' => 'a2']));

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
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune']))),
                'The composite rebuilt without the relationship must enforce uniqueness of the attributes left',
            );
            $database->createDocument($books, new Document([Document::ID => 'b4', 'name' => 'Frank']));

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
                $this->captureIndexingError(static fn () => $database->createDocument($owners, new Document([Document::ID => 'o3', 'name' => 'alpha']))),
                'The parent composite rebuilt without the relationship must still be unique',
            );
            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($partners, new Document([Document::ID => 'c3', 'name' => 'alpha']))),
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

            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'author' => 'a2']));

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
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune', 'author' => 'a1']))),
                'A refused delete must leave the original unique index enforced',
            );
            $database->createDocument($books, new Document([Document::ID => 'b4', 'name' => 'Dune', 'author' => 'a3']));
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
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));

            $database->updateRelationship($books, 'author', new Update(key: 'writer'));

            $renamed = $this->findIndexingIndex($database, $books, 'name_author');
            $this->assertNotNull($renamed);
            $this->assertSame(['name', 'writer'], $renamed->attributes);
            $this->assertSame([OrderDirection::Asc, OrderDirection::Desc], $renamed->orders);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'writer' => 'a1']))),
                'A unique index must still refuse a duplicate after its relationship key is renamed',
            );
            $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune', 'writer' => 'a2']));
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
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
            }
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));

            $database->updateRelationship($authors, 'books', new Update(twoWayKey: 'writer'));

            $this->assertSame(['writer', 'name'], $this->findIndexingIndex($database, $books, 'author_name')?->attributes, 'Renaming the twoWayKey from the parent must rename it in the child index');

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'writer' => 'a1']))),
                'A unique index must still refuse a duplicate after its relationship twoWayKey is renamed',
            );
            $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune', 'writer' => 'a2']));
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
            $database->createDocument($partners, new Document([Document::ID => 'c2', 'name' => 'beta']));
            $database->createDocument($owners, new Document([Document::ID => 'o2', 'name' => 'alpha', 'partner' => 'c2']));

            $database->deleteCollection($owners);

            $this->assertNull($database->findCollection($owners), 'The owning collection must be deleted even when its own pruned index would be violated');
            $this->assertNotContains('owner', $this->indexingAttributeKeys($database, $partners));
            $this->assertSame(['owner_name'], $this->indexingIndexKeys($database, $partners));
            $this->assertSame(['name'], $this->findIndexingIndex($database, $partners, 'owner_name')?->attributes);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($partners, new Document([Document::ID => 'c3', 'name' => 'alpha']))),
                'The surviving collection composite rebuilt without the relationship must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $owners, $partners);
        }
    }

    /**
     * @return array<string, array{RelationshipType, list<string>}>
     */
    public static function indexingSelfRelationships(): array
    {
        return [
            'oneToOne' => [RelationshipType::OneToOne, ['linked', 'linkedBy']],
            'oneToMany' => [RelationshipType::OneToMany, ['linkedBy']],
            'manyToOne' => [RelationshipType::ManyToOne, ['linked']],
        ];
    }

    /**
     * @param  list<string>  $stored  The keys of the relationship that store a value on the collection
     */
    #[DataProvider('indexingSelfRelationships')]
    public function testASelfRelationshipIsCreatedRenamedAndDeletedWithItsIndexes(RelationshipType $type, array $stored): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $people = $this->createIndexingCollection($database, 'ixPeople_');
        $renames = ['linked' => 'link', 'linkedBy' => 'linkFrom'];
        $orders = [OrderDirection::Asc, OrderDirection::Desc];

        try {
            $database->createRelationship($people, match ($type) {
                RelationshipType::OneToOne => Relationship::oneToOne($people, key: 'linked', twoWay: true, twoWayKey: 'linkedBy'),
                RelationshipType::OneToMany => Relationship::oneToMany($people, key: 'linked', twoWay: true, twoWayKey: 'linkedBy'),
                RelationshipType::ManyToOne => Relationship::manyToOne($people, key: 'linked', twoWay: true, twoWayKey: 'linkedBy'),
                RelationshipType::ManyToMany => throw new LogicException('A manyToMany relationship stores no value on its collection'),
            });

            $attributes = $this->indexingAttributeKeys($database, $people);
            $this->assertContains('linked', $attributes, 'A self relationship must keep its key after its twoWayKey is stored');
            $this->assertContains('linkedBy', $attributes, 'A self relationship must keep its twoWayKey');

            foreach ($stored as $position => $key) {
                $database->createIndex($people, Index::unique(key: 'by_'.$key, attributes: [$key, 'name'], orders: [OrderDirection::Asc, $orders[$position]]));
            }

            $database->createDocument($people, new Document([Document::ID => 'p1', 'name' => 'alpha']));
            $database->createDocument($people, new Document([Document::ID => 'p2', 'name' => 'beta']));

            $database->updateRelationship($people, 'linked', new Update(key: 'link', twoWayKey: 'linkFrom'));

            $attributes = $this->indexingAttributeKeys($database, $people);
            $this->assertContains('link', $attributes);
            $this->assertContains('linkFrom', $attributes);
            $this->assertNotContains('linked', $attributes);
            $this->assertNotContains('linkedBy', $attributes);

            $expected = [];
            foreach ($stored as $key) {
                $renamed = $renames[$key];
                $expected[] = 'by_'.$key;
                $expected[] = '_index_'.$renamed;
                $this->assertSame([$renamed, 'name'], $this->findIndexingIndex($database, $people, 'by_'.$key)?->attributes, 'Renaming both keys of a self relationship must rename '.$key.' in the user index');
                $this->assertSame([$renamed], $this->findIndexingIndex($database, $people, '_index_'.$renamed)?->attributes, 'Renaming both keys of a self relationship must rename its own index on '.$key);
            }
            \sort($expected);
            $this->assertSame($expected, $this->indexingIndexKeys($database, $people));

            $written = $renames[$stored[0]];
            $database->createDocument($people, new Document([Document::ID => 'p3', 'name' => 'gamma', $written => 'p1']));
            $this->assertSame('p1', $this->indexingRelatedId($database->getDocument($people, 'p3')->getAttribute($written)), 'A renamed self relationship key must store its value');

            $database->deleteRelationship($people, 'link');

            $attributes = $this->indexingAttributeKeys($database, $people);
            $this->assertNotContains('link', $attributes, 'Deleting a self relationship must remove its key');
            $this->assertNotContains('linkFrom', $attributes, 'Deleting a self relationship must remove its twoWayKey');

            $expected = \array_map(static fn (string $key): string => 'by_'.$key, $stored);
            \sort($expected);
            $this->assertSame($expected, $this->indexingIndexKeys($database, $people), 'Deleting a self relationship must prune both its keys from the user indexes and delete its own');

            foreach ($stored as $position => $key) {
                $rebuilt = $this->findIndexingIndex($database, $people, 'by_'.$key);
                $this->assertNotNull($rebuilt);
                $this->assertSame(IndexType::Unique, $rebuilt->type);
                $this->assertSame(['name'], $rebuilt->attributes);
                $this->assertSame([$orders[$position]], $rebuilt->orders);
            }

            $this->assertIndexingSchemaForgets($database, $people, 'link', 'linkFrom');

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($people, new Document([Document::ID => 'p4', 'name' => 'alpha']))),
                'A user index pruned of both keys of a self relationship must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $people);
        }
    }

    public function testAPrunedUniqueBesideARelationshipIndexSurvivesAsAUnique(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);
        $shelves = $this->createIndexingCollection($database, 'ixShelves_');
        $orders = $database->getAdapter()->supports(Capability::IndexIdentical) ? [] : [OrderDirection::Desc, OrderDirection::Asc];

        try {
            $database->createRelationship($books, Relationship::manyToOne($shelves, key: 'shelf', twoWayKey: 'shelved'));
            $database->createIndex($books, Index::unique(key: 'author_shelf', attributes: ['author', 'shelf'], orders: $orders));

            foreach (['s1', 's2'] as $id) {
                $database->createDocument($shelves, new Document([Document::ID => $id, 'name' => $id]));
            }
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1', 'shelf' => 's1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Emma', 'author' => 'a2', 'shelf' => 's1']));

            $database->deleteRelationship($books, 'shelf');

            $this->assertNotContains('shelf', $this->indexingAttributeKeys($database, $books));
            $this->assertSame(['_index_author', 'author_shelf'], $this->indexingIndexKeys($database, $books), 'A unique pruned to the attributes of a relationship index must not be deleted as identical to it');

            $rebuilt = $this->findIndexingIndex($database, $books, 'author_shelf');
            $this->assertNotNull($rebuilt);
            $this->assertSame(IndexType::Unique, $rebuilt->type);
            $this->assertSame(['author'], $rebuilt->attributes);
            $this->assertSame(\array_slice($orders, 0, 1), $rebuilt->orders);

            $relationshipIndex = $this->findIndexingIndex($database, $books, '_index_author');
            $this->assertNotNull($relationshipIndex);
            $this->assertSame(IndexType::Key, $relationshipIndex->type);
            $this->assertSame(['author'], $relationshipIndex->attributes);

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Frank', 'author' => 'a1']))),
                'The unique rebuilt beside the relationship index must still refuse a duplicate',
            );
            $database->createDocument($books, new Document([Document::ID => 'b4', 'name' => 'Gone', 'author' => 'a3']));
            $this->assertSame('a3', $this->indexingRelatedId($database->getDocument($books, 'b4')->getAttribute('author')));
        } finally {
            $this->dropIndexingCollections($database, $books, $authors, $shelves);
        }
    }

    public function testAPrunedKeyIndexBesideAFulltextIndexIsRebuilt(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database) || ! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createIndex($books, Index::fulltext(key: 'name_search', attributes: ['name']));
            $database->createIndex($books, Index::key(key: 'author_name', attributes: ['author', 'name']));

            $database->deleteRelationship($books, 'author');

            $this->assertSame(['author_name', 'name_search'], $this->indexingIndexKeys($database, $books), 'A key index pruned to the attributes of a fulltext index must be rebuilt, not deleted as identical');

            $rebuilt = $this->findIndexingIndex($database, $books, 'author_name');
            $this->assertNotNull($rebuilt);
            $this->assertSame(IndexType::Key, $rebuilt->type);
            $this->assertSame(['name'], $rebuilt->attributes);

            $fulltext = $this->findIndexingIndex($database, $books, 'name_search');
            $this->assertNotNull($fulltext);
            $this->assertSame(IndexType::Fulltext, $fulltext->type);
            $this->assertSame(['name'], $fulltext->attributes);
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testPruningARelationshipKeepsTheIndexOrder(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createAttribute($books, Attribute::string(key: 'tag', size: 64));
            $database->createIndex($books, Index::key(key: 'zeta_tag', attributes: ['tag']));
            $database->createIndex($books, Index::unique(key: 'name_author', attributes: ['name', 'author'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
            $database->createIndex($books, Index::key(key: 'alpha_tag_name', attributes: ['tag', 'name']));
            $database->createIndex($books, Index::key(key: 'author_tag', attributes: ['author', 'tag'], orders: [OrderDirection::Desc, OrderDirection::Desc]));

            $original = ['_index_author', 'zeta_tag', 'name_author', 'alpha_tag_name', 'author_tag'];
            $this->assertSame($original, $this->indexingIndexOrder($database, $books));

            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'author' => 'a2']));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->deleteRelationship($books, 'author')),
                'Deleting a relationship whose pruned unique index the data violates must be refused as a Duplicate',
            );
            $this->assertSame($original, $this->indexingIndexOrder($database, $books), 'A refused prune must restore the indexes in their original order');

            $database->deleteDocument($books, 'b2');
            $database->deleteRelationship($books, 'author');

            $this->assertSame(['zeta_tag', 'name_author', 'alpha_tag_name', 'author_tag'], $this->indexingIndexOrder($database, $books), 'A rebuilt index must keep the position of the index it replaces');
            $this->assertSame(['name'], $this->findIndexingIndex($database, $books, 'name_author')?->attributes);

            $pruned = $this->findIndexingIndex($database, $books, 'author_tag');
            $this->assertNotNull($pruned);
            $this->assertSame(['tag'], $pruned->attributes);
            $this->assertSame([OrderDirection::Desc], $pruned->orders);
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testAnIndexOverARelationshipLongerThanTheMaximumIsRefused(): void
    {
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();
        $maximum = $adapter->limits()->indexLength;
        if (! $this->supportsIndexingRelationships($database) || ! $adapter->supports(Capability::DefinedAttributes) || $maximum <= 0) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$books, $authors] = $this->createIndexingLibrary($database);

        try {
            $database->createAttribute($books, Attribute::string(key: 'title', size: $maximum - 1));

            $error = $this->captureIndexingError(static fn () => $database->createIndex($books, Index::key(key: 'author_title', attributes: ['author', 'title'])));

            $this->assertInstanceOf(IndexException::class, $error, 'An index over a relationship and a string filling the rest of the maximum must count the relationship at its column width');
            $this->assertSame('Index length is longer than the maximum: '.$maximum, $error->getMessage());
            $this->assertNull($this->findIndexingIndex($database, $books, 'author_title'), 'A refused index must leave no metadata behind');

            $database->createIndex($books, Index::key(key: 'author_name', attributes: ['author', 'name']));
            $this->assertSame(['author', 'name'], $this->findIndexingIndex($database, $books, 'author_name')?->attributes, 'An index over a relationship within the maximum must be created');
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testDeletingTheRelatedCollectionOfAOneWayManyToOneForgetsTheRelationship(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $titles = $this->createIndexingCollection($database, 'ixTitles_');
        $publishers = $this->createIndexingCollection($database, 'ixPublishers_');

        try {
            $database->createRelationship($titles, Relationship::manyToOne($publishers, key: 'publisher'));
            $database->createIndex($titles, Index::unique(key: 'name_publisher', attributes: ['name', 'publisher']));
            $database->createIndex($titles, Index::key(key: 'by_publisher', attributes: ['publisher'], orders: [OrderDirection::Desc]));

            $database->createDocument($publishers, new Document([Document::ID => 'u1', 'name' => 'house']));
            $database->createDocument($titles, new Document([Document::ID => 't1', 'name' => 'Dune', 'publisher' => 'u1']));
            $database->createDocument($titles, new Document([Document::ID => 't2', 'name' => 'Emma', 'publisher' => 'u1']));

            $database->deleteCollection($publishers);

            $this->assertNull($database->findCollection($publishers));
            $this->assertNotContains('publisher', $this->indexingAttributeKeys($database, $titles), 'Deleting the related collection must remove the relationship from the parent');
            $this->assertSame(['name_publisher'], $this->indexingIndexKeys($database, $titles), 'Deleting the related collection must delete the relationship index and the indexes left empty on the parent');

            $rebuilt = $this->findIndexingIndex($database, $titles, 'name_publisher');
            $this->assertNotNull($rebuilt);
            $this->assertSame(IndexType::Unique, $rebuilt->type);
            $this->assertSame(['name'], $rebuilt->attributes);

            $this->assertIndexingSchemaForgets($database, $titles, 'publisher');

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($titles, new Document([Document::ID => 't3', 'name' => 'Dune']))),
                'The parent composite rebuilt without the relationship must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $titles, $publishers);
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
            $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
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

        $database->createDocument($partners, new Document([Document::ID => 'c1', 'name' => 'alpha']));
        $database->createDocument($owners, new Document([Document::ID => 'o1', 'name' => 'alpha', 'partner' => 'c1']));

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
    private function indexingIndexOrder(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection($collection)->indexes());
    }

    private function assertIndexingSchemaForgets(Database $database, string $collection, string ...$keys): void
    {
        $forgotten = \array_map(\strtolower(...), $keys);

        foreach ($database->getSchemaAttributes($collection) as $column) {
            $this->assertNotContains(\strtolower($column->name), $forgotten, 'The engine must no longer hold the column '.$column->name);
        }

        foreach ($database->getSchemaIndexes($collection) as $index) {
            $this->assertSame([], \array_values(\array_intersect(\array_map(\strtolower(...), $index->columns), $forgotten)), 'The engine index '.$index->name.' must no longer cover a forgotten column');
        }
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
