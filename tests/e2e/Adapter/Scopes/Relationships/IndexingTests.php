<?php

namespace Tests\E2E\Adapter\Scopes\Relationships;

use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use Throwable;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update as AttributeUpdate;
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
use Utopia\Database\Storage;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

trait IndexingTests
{
    /**
     * @return array<string, array{RelationshipType, bool, RelationshipSide, ?string}>
     */
    public static function indexingRelationshipSides(): array
    {
        return [
            'manyToMany twoWay parent' => [RelationshipType::ManyToMany, true, RelationshipSide::Parent, 'Cannot index relationship "linked": its value is stored in a junction collection.'],
            'manyToMany twoWay child' => [RelationshipType::ManyToMany, true, RelationshipSide::Child, 'Cannot index relationship "linkedBy": its value is stored in a junction collection.'],
            'manyToMany oneWay parent' => [RelationshipType::ManyToMany, false, RelationshipSide::Parent, 'Cannot index relationship "linked": its value is stored in a junction collection.'],
            'manyToMany oneWay child' => [RelationshipType::ManyToMany, false, RelationshipSide::Child, 'Cannot index relationship "linkedBy": its value is stored in a junction collection.'],
            'oneToMany twoWay parent' => [RelationshipType::OneToMany, true, RelationshipSide::Parent, 'Cannot index relationship "linked": its value is stored on the related collection.'],
            'oneToMany twoWay child' => [RelationshipType::OneToMany, true, RelationshipSide::Child, null],
            'oneToMany oneWay parent' => [RelationshipType::OneToMany, false, RelationshipSide::Parent, 'Cannot index relationship "linked": its value is stored on the related collection.'],
            'oneToMany oneWay child' => [RelationshipType::OneToMany, false, RelationshipSide::Child, null],
            'manyToOne twoWay parent' => [RelationshipType::ManyToOne, true, RelationshipSide::Parent, null],
            'manyToOne twoWay child' => [RelationshipType::ManyToOne, true, RelationshipSide::Child, 'Cannot index relationship "linkedBy": its value is stored on the related collection.'],
            'manyToOne oneWay parent' => [RelationshipType::ManyToOne, false, RelationshipSide::Parent, null],
            'manyToOne oneWay child' => [RelationshipType::ManyToOne, false, RelationshipSide::Child, 'Cannot index relationship "linkedBy": its value is stored on the related collection.'],
            'oneToOne twoWay parent' => [RelationshipType::OneToOne, true, RelationshipSide::Parent, null],
            'oneToOne twoWay child' => [RelationshipType::OneToOne, true, RelationshipSide::Child, null],
            'oneToOne oneWay parent' => [RelationshipType::OneToOne, false, RelationshipSide::Parent, null],
            'oneToOne oneWay child' => [RelationshipType::OneToOne, false, RelationshipSide::Child, 'Cannot index relationship "linkedBy": its value is stored on the related collection.'],
        ];
    }

    #[DataProvider('indexingRelationshipSides')]
    public function testIndexOnARelationshipSideNeedsAStoredValue(RelationshipType $type, bool $twoWay, RelationshipSide $side, ?string $message): void
    {
        $database = $this->getDatabase();
        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = $this->createIndexingCollection($database, 'ixOwners_');
        $children = $this->createIndexingCollection($database, 'ixItems_');

        try {
            $database->createRelationship($parents, $this->indexingRelationship($type, $children, 'linked', 'linkedBy', $twoWay));

            [$collection, $key] = $side === RelationshipSide::Parent ? [$parents, 'linked'] : [$children, 'linkedBy'];
            $index = Index::key(key: 'by_link', attributes: [$key, 'name']);

            if ($message === null || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $database->createIndex($collection, $index);
                $this->assertSame([$key, 'name'], $this->findIndexingIndex($database, $collection, 'by_link')?->attributes, 'An index on a relationship side that stores a value, or on an adapter without defined attributes, must be created');

                return;
            }

            $error = $this->captureIndexingError(static fn () => $database->createIndex($collection, $index));

            $this->assertInstanceOf(IndexException::class, $error, 'An index on a relationship side that stores no value must be refused as an Index error');
            $this->assertSame($message, $error->getMessage());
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

    /**
     * @return array<string, array{RelationshipType, list<OrderDirection>}>
     */
    public static function indexingRelationshipIndexTwins(): array
    {
        return [
            'manyToOne key without orders' => [RelationshipType::ManyToOne, []],
            'manyToOne key with ascending orders' => [RelationshipType::ManyToOne, [OrderDirection::Asc, OrderDirection::Asc]],
            'oneToOne unique without orders' => [RelationshipType::OneToOne, []],
            'oneToOne unique with ascending orders' => [RelationshipType::OneToOne, [OrderDirection::Asc, OrderDirection::Asc]],
        ];
    }

    /**
     * @param  list<OrderDirection>  $orders
     */
    #[DataProvider('indexingRelationshipIndexTwins')]
    public function testAPrunedIndexIdenticalToARelationshipIndexIsDeleted(RelationshipType $type, array $orders): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $books = $this->createIndexingCollection($database, 'ixBooks_');
        $authors = $this->createIndexingCollection($database, 'ixAuthors_');
        $shelves = $this->createIndexingCollection($database, 'ixShelves_');

        try {
            $database->createRelationship($books, $this->indexingRelationship($type, $authors, 'author', 'books'));
            $database->createRelationship($books, Relationship::manyToOne($shelves, key: 'shelf', twoWayKey: 'shelved'));

            $indexType = $type === RelationshipType::OneToOne ? IndexType::Unique : IndexType::Key;
            $database->createIndex($books, $indexType === IndexType::Unique
                ? Index::unique(key: 'author_shelf', attributes: ['author', 'shelf'], orders: $orders)
                : Index::key(key: 'author_shelf', attributes: ['author', 'shelf'], orders: $orders));

            $database->deleteRelationship($books, 'shelf');

            $this->assertNotContains('shelf', $this->indexingAttributeKeys($database, $books));
            $this->assertSame(['_index_author'], $this->indexingIndexOrder($database, $books), 'A pruned index of the same type, attributes and orders as the index of a relationship, unset orders read as ascending, must be deleted as a duplicate');

            $relationshipIndex = $this->findIndexingIndex($database, $books, '_index_author');
            $this->assertNotNull($relationshipIndex);
            $this->assertSame($indexType, $relationshipIndex->type);
            $this->assertSame(['author'], $relationshipIndex->attributes);
            $this->assertIndexingSchemaMatches($database, $books, 'shelf');

            $database->createIndex($books, Index::key(key: 'author_shelf', attributes: ['name']));
            $this->assertSame(['_index_author', 'author_shelf'], $this->indexingIndexOrder($database, $books), 'The key of an index deleted as a duplicate of a relationship index must be reusable');
        } finally {
            $this->dropIndexingCollections($database, $books, $authors, $shelves);
        }
    }

    /**
     * @return array<string, array{list<OrderDirection>}>
     */
    public static function indexingRelationshipIndexOrders(): array
    {
        return [
            'without orders' => [[]],
            'with ascending orders' => [[OrderDirection::Asc, OrderDirection::Asc]],
        ];
    }

    /**
     * @param  list<OrderDirection>  $orders
     */
    #[DataProvider('indexingRelationshipIndexOrders')]
    public function testAPrunedKeyBesideAUniqueRelationshipIndexIsRebuiltOrRefusedWhole(array $orders): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $books = $this->createIndexingCollection($database, 'ixBooks_');
        $authors = $this->createIndexingCollection($database, 'ixAuthors_');
        $shelves = $this->createIndexingCollection($database, 'ixShelves_');

        try {
            $database->createRelationship($books, Relationship::oneToOne($authors, key: 'author', twoWayKey: 'book'));
            $database->createRelationship($books, Relationship::manyToOne($shelves, key: 'shelf', twoWayKey: 'shelved'));
            $database->createIndex($books, Index::key(key: 'author_shelf', attributes: ['author', 'shelf'], orders: $orders));

            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
            }
            $database->createDocument($shelves, new Document([Document::ID => 's1', 'name' => 's1']));
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'author' => 'a1', 'shelf' => 's1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Emma', 'author' => 'a2', 'shelf' => 's1']));

            $original = ['_index_author', '_index_shelf', 'author_shelf'];
            $this->assertSame($original, $this->indexingIndexOrder($database, $books));

            $error = $this->captureIndexingError(static fn () => $database->deleteRelationship($books, 'shelf'));

            if ($error !== null) {
                $this->assertInstanceOf(DuplicateException::class, $error, 'An engine refusing a rebuilt key beside an equivalent unique index must refuse the delete as a Duplicate');
                $this->assertFalse($database->getAdapter()->supports(Capability::IndexIdentical), 'An adapter that holds identical indexes must rebuild the pruned key beside the unique relationship index');
                $this->assertContains('shelf', $this->indexingAttributeKeys($database, $books), 'A refused delete must keep the relationship');
                $this->assertContains('shelved', $this->indexingAttributeKeys($database, $shelves), 'A refused delete must keep the inverse of the relationship');
                $this->assertSame($original, $this->indexingIndexOrder($database, $books), 'A refused delete must restore every index in its original order');

                $restored = $this->findIndexingIndex($database, $books, 'author_shelf');
                $this->assertNotNull($restored);
                $this->assertSame(IndexType::Key, $restored->type);
                $this->assertSame(['author', 'shelf'], $restored->attributes);
                $this->assertSame($orders, $restored->orders);
                $this->assertIndexingSchemaMatches($database, $books);
                $this->assertSame('s1', $this->indexingRelatedId($database->getDocument($books, 'b1')->getAttribute('shelf')));

                return;
            }

            $this->assertNotContains('shelf', $this->indexingAttributeKeys($database, $books));
            $this->assertSame(['_index_author', 'author_shelf'], $this->indexingIndexOrder($database, $books), 'A pruned key beside a unique relationship index on the same attributes must be rebuilt in place, not deleted');

            $rebuilt = $this->findIndexingIndex($database, $books, 'author_shelf');
            $this->assertNotNull($rebuilt);
            $this->assertSame(IndexType::Key, $rebuilt->type);
            $this->assertSame(['author'], $rebuilt->attributes);
            $this->assertSame(\array_slice($orders, 0, 1), $rebuilt->orders);

            $relationshipIndex = $this->findIndexingIndex($database, $books, '_index_author');
            $this->assertNotNull($relationshipIndex);
            $this->assertSame(IndexType::Unique, $relationshipIndex->type);
            $this->assertIndexingSchemaMatches($database, $books, 'shelf');
        } finally {
            $this->dropIndexingCollections($database, $books, $authors, $shelves);
        }
    }

    /**
     * @return array<string, array{bool, ?string}>
     */
    public static function indexingOneWayFlips(): array
    {
        return [
            'from the parent' => [false, null],
            'from the child' => [true, null],
            'from the parent renaming the child key' => [false, 'holder'],
            'from the child renaming the child key' => [true, 'holder'],
        ];
    }

    #[DataProvider('indexingOneWayFlips')]
    public function testMakingAOneToOneOneWayShrinksEveryChildIndex(bool $fromChild, ?string $rename): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$owners, $partners] = $this->createIndexingPartnership($database);
        $childKey = $rename ?? 'owner';

        try {
            $database->createAttribute($partners, Attribute::string(key: 'tag', size: 64));
            $database->createIndex($partners, Index::key(key: 'owner_tag', attributes: ['owner', 'tag'], orders: [OrderDirection::Desc, OrderDirection::Desc]));
            $database->createIndex($partners, Index::key(key: 'alpha_tag', attributes: ['tag']));
            $this->assertSame(['_index_owner', 'owner_name', 'owner_tag', 'alpha_tag'], $this->indexingIndexOrder($database, $partners));

            $database->updateRelationship(
                $fromChild ? $partners : $owners,
                $fromChild ? 'owner' : 'partner',
                $fromChild ? new Update(key: $rename, twoWay: false) : new Update(twoWayKey: $rename, twoWay: false),
            );

            $this->assertFalse($this->indexingRelationshipOf($database, $owners, 'partner')->twoWay, 'The parent side must be one-way after the flip');
            $this->assertFalse($this->indexingRelationshipOf($database, $partners, $childKey)->twoWay, 'The child side must be one-way after the flip');
            if ($rename !== null) {
                $this->assertNotContains('owner', $this->indexingAttributeKeys($database, $partners), 'A flip combined with a rename must rename the child key');
            }

            $this->assertSame(['owner_name', 'owner_tag', 'alpha_tag'], $this->indexingIndexOrder($database, $partners), 'Making a one-to-one one-way must shrink every child index naming the child key, its own index included, keeping the positions of the rest');

            $shrunk = $this->findIndexingIndex($database, $partners, 'owner_name');
            $this->assertNotNull($shrunk);
            $this->assertSame(IndexType::Unique, $shrunk->type);
            $this->assertSame(['name'], $shrunk->attributes);

            $pruned = $this->findIndexingIndex($database, $partners, 'owner_tag');
            $this->assertNotNull($pruned);
            $this->assertSame(['tag'], $pruned->attributes);
            $this->assertSame([OrderDirection::Desc], $pruned->orders);

            $this->assertSame(['_index_partner', 'partner_name'], $this->indexingIndexOrder($database, $owners), 'Making a one-to-one one-way must leave the parent indexes alone');
            $this->assertSame(['partner', 'name'], $this->findIndexingIndex($database, $owners, 'partner_name')?->attributes);

            $this->assertIndexingSchemaMatches($database, $partners, 'owner', $childKey);
            $this->assertIndexingSchemaMatches($database, $owners);

            $this->assertSame(128, $database->updateAttribute($partners, 'name', new AttributeUpdate(size: 128))->size, 'An attribute that shared an index with the child key must stay updatable after the flip');

            $error = $this->captureIndexingError(static fn () => $database->createIndex($partners, Index::key(key: 'by_child', attributes: [$childKey])));

            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                $this->assertInstanceOf(IndexException::class, $error, 'An index on the child key of a one-way one-to-one must be refused');
                $this->assertSame('Cannot index relationship "'.$childKey.'": its value is stored on the related collection.', $error->getMessage());
                $this->assertNull($this->findIndexingIndex($database, $partners, 'by_child'), 'A refused index must leave no metadata behind');
            } else {
                $this->assertNull($error, 'An adapter without defined attributes must accept an index on the child key');
                $this->assertSame([$childKey], $this->findIndexingIndex($database, $partners, 'by_child')?->attributes);
            }

            $this->assertSame('c1', $this->indexingRelatedId($database->getDocument($owners, 'o1')->getAttribute('partner')), 'The parent must keep its value after the flip');
        } finally {
            $this->dropIndexingCollections($database, $partners, $owners);
        }
    }

    public function testAOneWayFlipRefusedByAShrunkUniqueIndexKeepsEverything(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        [$owners, $partners] = $this->createIndexingPartnership($database);

        try {
            $database->createDocument($partners, new Document([Document::ID => 'c2', 'name' => 'alpha']));

            $original = ['_index_owner', 'owner_name'];
            $this->assertSame($original, $this->indexingIndexOrder($database, $partners));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->updateRelationship($owners, 'partner', new Update(twoWay: false))),
                'Making a one-to-one one-way whose shrunk child unique index the data violates must be refused as a Duplicate',
            );

            $this->assertTrue($this->indexingRelationshipOf($database, $owners, 'partner')->twoWay, 'A refused flip must keep the parent side two-way');
            $this->assertTrue($this->indexingRelationshipOf($database, $partners, 'owner')->twoWay, 'A refused flip must keep the child side two-way');
            $this->assertSame($original, $this->indexingIndexOrder($database, $partners), 'A refused flip must restore every child index in its original order');
            $this->assertSame(['owner'], $this->findIndexingIndex($database, $partners, '_index_owner')?->attributes);
            $this->assertSame(['owner', 'name'], $this->findIndexingIndex($database, $partners, 'owner_name')?->attributes, 'A refused flip must leave the original index metadata');
            $this->assertIndexingSchemaMatches($database, $partners);

            $this->assertSame('o1', $this->indexingRelatedId($database->getDocument($partners, 'c1')->getAttribute('owner')), 'A refused flip must keep the child value');
            $database->createDocument($partners, new Document([Document::ID => 'c3', 'name' => 'beta']));
        } finally {
            $this->dropIndexingCollections($database, $partners, $owners);
        }
    }

    /**
     * @return array<string, array{RelationshipType, bool, RelationshipSide}>
     */
    public static function indexingCollectionCascades(): array
    {
        $cases = [];
        foreach (RelationshipType::cases() as $type) {
            foreach ([true, false] as $twoWay) {
                foreach (RelationshipSide::cases() as $deleted) {
                    $cases[$type->value.' '.($twoWay ? 'twoWay' : 'oneWay').' deleting the '.$deleted->value] = [$type, $twoWay, $deleted];
                }
            }
        }

        return $cases;
    }

    #[DataProvider('indexingCollectionCascades')]
    public function testDeletingACollectionShrinksTheIndexesOfItsRelatedCollection(RelationshipType $type, bool $twoWay, RelationshipSide $deleted): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = $this->createIndexingCollection($database, 'ixOwners_');
        $children = $this->createIndexingCollection($database, 'ixItems_');
        $relationship = $this->indexingRelationship($type, $children, 'linked', 'linkedBy', $twoWay);
        $survivorSide = $deleted === RelationshipSide::Parent ? RelationshipSide::Child : RelationshipSide::Parent;
        [$doomed, $doomedKey] = $deleted === RelationshipSide::Parent ? [$parents, 'linked'] : [$children, 'linkedBy'];
        [$survivor, $survivorKey] = $deleted === RelationshipSide::Parent ? [$children, 'linkedBy'] : [$parents, 'linked'];
        $stored = $relationship->hasColumn($survivorSide);

        try {
            $database->createRelationship($parents, $relationship);

            if ($relationship->hasColumn($deleted)) {
                $database->createIndex($doomed, Index::key(key: 'by_link', attributes: [$doomedKey, 'name']));
            }

            $database->createIndex($survivor, Index::key(key: 'zeta_name', attributes: ['name'], orders: [OrderDirection::Desc]));
            if ($stored) {
                $database->createIndex($survivor, Index::unique(key: 'by_link', attributes: [$survivorKey, 'name'], orders: [OrderDirection::Desc, OrderDirection::Asc]));
            }

            $database->createDocument($survivor, new Document([Document::ID => 'v1', 'name' => 'alpha']));
            $database->createDocument($survivor, new Document([Document::ID => 'v2', 'name' => 'beta']));

            $database->deleteCollection($doomed);

            $this->assertNull($database->findCollection($doomed));
            $this->assertSame(['name'], $this->indexingAttributeKeys($database, $survivor), 'Deleting a collection must remove its relationship from the related collection');
            $this->assertSame($stored ? ['zeta_name', 'by_link'] : ['zeta_name'], $this->indexingIndexOrder($database, $survivor), 'Deleting a collection must delete the relationship index of the related collection and shrink its other indexes in place');

            if ($stored) {
                $rebuilt = $this->findIndexingIndex($database, $survivor, 'by_link');
                $this->assertNotNull($rebuilt);
                $this->assertSame(IndexType::Unique, $rebuilt->type);
                $this->assertSame(['name'], $rebuilt->attributes);
                $this->assertSame([OrderDirection::Asc], $rebuilt->orders);
            }

            $this->assertIndexingSchemaForgets($database, $survivor, $survivorKey);
            $this->assertIndexingSchemaMatches($database, $survivor, $survivorKey);

            if ($stored) {
                $this->assertInstanceOf(
                    DuplicateException::class,
                    $this->captureIndexingError(static fn () => $database->createDocument($survivor, new Document([Document::ID => 'v3', 'name' => 'alpha']))),
                    'The related collection unique rebuilt without the relationship must still be unique',
                );
            }
            $database->createDocument($survivor, new Document([Document::ID => 'v4', 'name' => 'gamma']));
        } finally {
            $this->dropIndexingCollections($database, $parents, $children);
        }
    }

    public function testDeletingACollectionShrinksAnIndexOverSeveralOfItsRelationships(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authors = $this->createIndexingCollection($database, 'ixAuthors_');
        $books = $this->createIndexingCollection($database, 'ixBooks_');

        try {
            $database->createRelationship($authors, Relationship::oneToMany($books, key: 'written', twoWay: true, twoWayKey: 'writer'));
            $database->createRelationship($authors, Relationship::oneToMany($books, key: 'edited', twoWay: true, twoWayKey: 'editor'));
            $database->createIndex($books, Index::unique(key: 'credits', attributes: ['writer', 'editor', 'name'], orders: [OrderDirection::Desc, OrderDirection::Desc, OrderDirection::Asc]));
            $this->assertSame(['_index_writer', '_index_editor', 'credits'], $this->indexingIndexOrder($database, $books));

            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
            }
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'writer' => 'a1', 'editor' => 'a2']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Emma', 'writer' => 'a2', 'editor' => 'a1']));

            $database->deleteCollection($authors);

            $this->assertNull($database->findCollection($authors));
            $this->assertSame(['name'], $this->indexingAttributeKeys($database, $books), 'Deleting a collection must remove every one of its relationships from the related collection');
            $this->assertSame(['credits'], $this->indexingIndexOrder($database, $books), 'Deleting a collection must shrink an index over several of its relationships and delete their own indexes');

            $credits = $this->findIndexingIndex($database, $books, 'credits');
            $this->assertNotNull($credits);
            $this->assertSame(IndexType::Unique, $credits->type);
            $this->assertSame(['name'], $credits->attributes);
            $this->assertSame([OrderDirection::Asc], $credits->orders);

            $this->assertIndexingSchemaForgets($database, $books, 'writer', 'editor');
            $this->assertIndexingSchemaMatches($database, $books, 'writer', 'editor');

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune']))),
                'An index shrunk of several relationships must still be unique',
            );
        } finally {
            $this->dropIndexingCollections($database, $books, $authors);
        }
    }

    public function testACollectionDeleteRefusedByAShrunkUniqueIndexKeepsEveryRelationship(): void
    {
        $database = $this->getDatabase();
        if (! $this->supportsIndexingRelationships($database)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authors = $this->createIndexingCollection($database, 'ixAuthors_');
        $shelves = $this->createIndexingCollection($database, 'ixShelves_');
        $books = $this->createIndexingCollection($database, 'ixBooks_');

        try {
            $database->createRelationship($authors, Relationship::oneToMany($shelves, key: 'shelves', twoWay: true, twoWayKey: 'keeper'));
            $database->createRelationship($authors, Relationship::oneToMany($books, key: 'written', twoWay: true, twoWayKey: 'writer'));
            $database->createIndex($shelves, Index::unique(key: 'keeper_name', attributes: ['keeper', 'name']));
            $database->createIndex($shelves, Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Desc]));
            $database->createIndex($books, Index::unique(key: 'writer_name', attributes: ['writer', 'name']));

            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
            }
            $database->createDocument($shelves, new Document([Document::ID => 's1', 'name' => 'top', 'keeper' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b1', 'name' => 'Dune', 'writer' => 'a1']));
            $database->createDocument($books, new Document([Document::ID => 'b2', 'name' => 'Dune', 'writer' => 'a2']));

            $shelfIndexes = ['_index_keeper', 'keeper_name', 'by_name'];
            $bookIndexes = ['_index_writer', 'writer_name'];
            $this->assertSame($shelfIndexes, $this->indexingIndexOrder($database, $shelves));
            $this->assertSame($bookIndexes, $this->indexingIndexOrder($database, $books));

            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->deleteCollection($authors)),
                'Deleting a collection whose related collection unique index the data violates once shrunk must be refused as a Duplicate',
            );

            $this->assertNotNull($database->findCollection($authors), 'A refused collection delete must keep the collection');
            $this->assertSame(['name', 'shelves', 'written'], $this->indexingAttributeKeys($database, $authors), 'A refused collection delete must keep every relationship');
            $this->assertContains('keeper', $this->indexingAttributeKeys($database, $shelves));
            $this->assertContains('writer', $this->indexingAttributeKeys($database, $books));
            $this->assertSame($shelfIndexes, $this->indexingIndexOrder($database, $shelves), 'A refused collection delete must restore the indexes it already shrank on another related collection, in order');
            $this->assertSame($bookIndexes, $this->indexingIndexOrder($database, $books), 'A refused collection delete must restore the indexes of the violated collection, in order');
            $this->assertSame(['keeper', 'name'], $this->findIndexingIndex($database, $shelves, 'keeper_name')?->attributes);
            $this->assertSame(['writer', 'name'], $this->findIndexingIndex($database, $books, 'writer_name')?->attributes);
            $this->assertIndexingSchemaMatches($database, $shelves);
            $this->assertIndexingSchemaMatches($database, $books);

            $this->assertSame('a1', $this->indexingRelatedId($database->getDocument($shelves, 's1')->getAttribute('keeper')));
            $this->assertSame('a1', $this->indexingRelatedId($database->getDocument($books, 'b1')->getAttribute('writer')));
            $this->assertInstanceOf(
                DuplicateException::class,
                $this->captureIndexingError(static fn () => $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune', 'writer' => 'a1']))),
                'A refused collection delete must leave the original unique index enforced',
            );
        } finally {
            $this->dropIndexingCollections($database, $books, $shelves, $authors);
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

        $this->assertIndexingSchemaUnindexed($database, $collection, ...$keys);
    }

    private function assertIndexingSchemaUnindexed(Database $database, string $collection, string ...$keys): void
    {
        $forgotten = \array_map(\strtolower(...), $keys);

        foreach ($database->getSchemaIndexes($collection) as $index) {
            $this->assertSame([], \array_values(\array_intersect(\array_map(\strtolower(...), $index->columns), $forgotten)), 'The engine index '.$index->name.' must no longer cover a forgotten column');
        }
    }

    private function assertIndexingSchemaMatches(Database $database, string $collection, string ...$removed): void
    {
        if (! $database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            return;
        }

        $physical = [];
        foreach ($database->getSchemaIndexes($collection) as $index) {
            $columns = \array_values(\array_filter(
                \array_map(\strtolower(...), $index->columns),
                static fn (string $column): bool => $column !== Storage::TENANT,
            ));
            $physical[] = \implode(',', $columns);
        }

        $expected = [];
        foreach ($database->getCollection($collection)->indexes() as $index) {
            $columns = \implode(',', \array_map(\strtolower(...), $index->attributes));
            $expected[$columns] = ($expected[$columns] ?? 0) + 1;
        }

        foreach ($expected as $columns => $count) {
            $this->assertSame($count, \count(\array_keys($physical, (string) $columns, true)), 'The engine must hold one index on ('.$columns.') for each index on them in the metadata');
        }

        $this->assertIndexingSchemaUnindexed($database, $collection, ...$removed);
    }

    private function indexingRelationship(RelationshipType $type, string $related, string $key, string $twoWayKey, bool $twoWay = false): Relationship
    {
        return match ($type) {
            RelationshipType::OneToOne => Relationship::oneToOne($related, key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::OneToMany => Relationship::oneToMany($related, key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::ManyToOne => Relationship::manyToOne($related, key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::ManyToMany => Relationship::manyToMany($related, key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
        };
    }

    private function indexingRelationshipOf(Database $database, string $collection, string $key): Relationship
    {
        foreach ($database->getCollection($collection)->attributes() as $attribute) {
            if ($attribute->key === $key && $attribute->relationship !== null) {
                return $attribute->relationship;
            }
        }

        $this->fail('The relationship '.$key.' was not found on '.$collection);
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
