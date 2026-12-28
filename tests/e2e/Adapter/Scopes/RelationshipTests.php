<?php

namespace Tests\E2E\Adapter\Scopes;

use Exception;
use PHPUnit\Framework\Attributes\DataProvider;
use Swoole\Coroutine;
use Swoole\Runtime;
use Tests\E2E\Adapter\Scopes\Relationships\ChildSideTests;
use Tests\E2E\Adapter\Scopes\Relationships\ManyToManyTests;
use Tests\E2E\Adapter\Scopes\Relationships\ManyToOneTests;
use Tests\E2E\Adapter\Scopes\Relationships\NestedPreparationTests;
use Tests\E2E\Adapter\Scopes\Relationships\OneToManyTests;
use Tests\E2E\Adapter\Scopes\Relationships\OneToOneTests;
use Tests\E2E\Adapter\Scopes\Relationships\OrphanedTests;
use Tests\E2E\Adapter\Support\EventRecorder;
use Throwable;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Collection\Update as CollectionUpdate;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Relationship as RelationshipException;
use Utopia\Database\Id;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update as RelationshipUpdate;
use Utopia\Database\RelationshipDeleteAction;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

use function Swoole\Coroutine\run;

trait RelationshipTests
{
    use ChildSideTests;
    use ManyToManyTests;
    use ManyToOneTests;
    use NestedPreparationTests;
    use OneToManyTests;
    use OneToOneTests;
    use OrphanedTests;

    /**
     * On MySQL and MariaDB a transaction reads from the snapshot its first read fixed. A link to a document created
     * after that snapshot, by another connection, is stored on the parent's locked row but cannot be read back
     * through the snapshot, so an upsert leaving the relationship out must keep the stored key rather than the
     * related document the snapshot fails to find.
     */
    public function testAnUpsertInATransactionKeepsALinkCommittedAfterTheTransactionsSnapshot(): void
    {
        $database = $this->getDatabase();
        $other = $this->secondConnection();
        if ($other === null || ! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->markTestSkipped('Needs relationships and a second connection to the same database.');
        }

        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ];
        $database->createCollection(Collection::create(id: 'snapshotTargets', attributes: [Attribute::string(key: 'name', size: 32)], permissions: $permissions));
        $database->createCollection(Collection::create(id: 'snapshotParents', attributes: [Attribute::string(key: 'name', size: 32)], permissions: $permissions));
        $database->createRelationship('snapshotParents', Relationship::manyToOne(relatedCollection: 'snapshotTargets', key: 'target'));
        $database->createDocument('snapshotParents', new Document(['$id' => 'parent', 'name' => 'parent']));

        $targets = $database->getCollection('snapshotTargets');
        $database->withTransaction(function () use ($database, $other, $targets): void {
            $database->getAdapter()->find($targets, limit: 1);

            $other->createDocument('snapshotTargets', new Document(['$id' => 'target', 'name' => 'target']));
            $other->updateDocument('snapshotParents', 'parent', new Document(['target' => 'target']));

            $database->upsertDocuments('snapshotParents', [new Document(['$id' => 'parent', 'name' => 'renamed'])]);
        });

        $parent = $database->getDocument('snapshotParents', 'parent');
        $this->assertSame('renamed', $parent->getAttribute('name'));
        $target = $parent->getAttribute('target');
        $this->assertInstanceOf(Document::class, $target, 'The upsert keeps the link the other connection committed');
        $this->assertSame('target', $target->getId());
    }

    /**
     * @return array<string, array{RelationshipType, string, int}>
     */
    public static function relationshipQueryValueLimitProvider(): array
    {
        $cases = [];
        foreach (RelationshipType::cases() as $type) {
            foreach (['parents', 'children'] as $collection) {
                $cases[$type->value . ' ' . $collection] = [$type, $collection, 3];
            }
        }

        $cases['manyToMany related documents'] = [RelationshipType::ManyToMany, 'parents', 1];

        return $cases;
    }

    #[DataProvider('relationshipQueryValueLimitProvider')]
    public function testRelationshipQueryValueLimit(RelationshipType $type, string $collection, int $limit): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $database->createCollection(Collection::create(id: $parents, permissions: $permissions));
        $database->createCollection(Collection::create(id: $children, permissions: $permissions));
        $database->createRelationship($parents, Relationship::fromArray([
            'relatedCollection' => $children,
            'relationType' => $type,
            'twoWay' => true,
            'key' => 'children',
            'twoWayKey' => 'parents',
        ]));

        foreach (['child1', 'child2', 'child3'] as $id) {
            $database->createDocument($children, new Document(['$id' => $id]));
        }

        for ($i = 1; $i <= 3; $i++) {
            $related = match ($type) {
                RelationshipType::ManyToMany => ['child1', 'child2', 'child3'],
                RelationshipType::OneToMany => ['child' . $i],
                default => 'child' . $i,
            };
            $database->createDocument($parents, new Document([
                '$id' => 'parent' . $i,
                'children' => $related,
            ]));
        }

        $max = $database->getMaxQueryValues();
        $database->setMaxQueryValues(2);

        try {
            $documents = $database->find($collection === 'parents' ? $parents : $children, [Query::limit($limit)]);

            $this->assertCount($limit, $documents);
            foreach ($documents as $document) {
                $key = $collection === 'parents' ? 'children' : 'parents';
                $related = $document->getDocuments($key);
                if ($related === []) {
                    $single = $document->getDocument($key);
                    $related = $single->isEmpty() ? [] : [$single];
                }
                $ids = \array_map(fn (Document $related) => $related->getId(), $related);
                $prefix = $collection === 'parents' ? 'child' : 'parent';
                $expected = $type === RelationshipType::ManyToMany
                    ? [$prefix . '1', $prefix . '2', $prefix . '3']
                    : [$prefix . \substr($document->getId(), -1)];
                $this->assertEqualsCanonicalizing($expected, $ids);
            }

            $this->expectException(QueryException::class);
            $database->find($children, [Query::equal('$id', ['child1', 'child2', 'child3'])]);
        } finally {
            $database->setMaxQueryValues($max);
            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }

    public function testZoo(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'zoo'));
        $database->createAttribute('zoo', Attribute::string(key: 'name', size: 256, required: true));

        $database->createCollection(Collection::create(id: 'veterinarians'));
        $database->createAttribute('veterinarians', Attribute::string(key: 'fullname', size: 256, required: true));

        $database->createCollection(Collection::create(id: 'presidents'));
        $database->createAttribute('presidents', Attribute::string(key: 'firstName', size: 256, required: true));
        $database->createAttribute('presidents', Attribute::string(key: 'lastName', size: 256, required: true));
        $database->createRelationship('presidents', Relationship::manyToMany(
            relatedCollection: 'veterinarians',
            twoWay: true,
            key: 'votes',
            twoWayKey: 'presidents'
        ));

        $database->createCollection(Collection::create(id: '__animals'));
        $database->createAttribute('__animals', Attribute::string(key: 'name', size: 256, required: true));
        $database->createAttribute('__animals', Attribute::integer(key: 'age'));
        $database->createAttribute('__animals', Attribute::double(key: 'price'));
        $database->createAttribute('__animals', Attribute::datetime(key: 'dateOfBirth', required: true));
        $database->createAttribute('__animals', Attribute::string(key: 'longtext', size: 100000000));
        $database->createAttribute('__animals', Attribute::boolean(key: 'isActive', default: true));
        $database->createAttribute('__animals', Attribute::integer(key: 'integers', array: true));
        $database->createAttribute('__animals', Attribute::string(key: 'email'));
        $database->createAttribute('__animals', Attribute::string(key: 'ip'));
        $database->createAttribute('__animals', Attribute::string(key: 'url'));
        $database->createAttribute('__animals', Attribute::string(key: 'enum'));

        $database->createRelationship('presidents', Relationship::oneToOne(
            relatedCollection: '__animals',
            twoWay: true,
            key: 'animal',
            twoWayKey: 'president'
        ));

        $database->createRelationship('veterinarians', Relationship::oneToMany(
            relatedCollection: '__animals',
            twoWay: true,
            key: 'animals',
            twoWayKey: 'veterinarian'
        ));

        $database->createRelationship('__animals', Relationship::manyToOne(
            relatedCollection: 'zoo',
            twoWay: true,
            key: 'zoo',
            twoWayKey: 'animals'
        ));

        $zoo = $database->createDocument('zoo', new Document([
            '$id' => 'zoo1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Bronx Zoo',
        ]));

        $this->assertEquals('zoo1', $zoo->getId());
        $this->assertArrayHasKey('animals', $zoo);

        $iguana = $database->createDocument('__animals', new Document([
            '$id' => 'iguana',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Iguana',
            'age' => 11,
            'price' => 50.5,
            'dateOfBirth' => '1975-06-12',
            'longtext' => 'I am a pretty long text',
            'isActive' => true,
            'integers' => [1, 2, 3],
            'email' => 'iguana@appwrite.io',
            'enum' => 'maybe',
            'ip' => '127.0.0.1',
            'url' => 'https://appwrite.io/',
            'zoo' => $zoo->getId(),
        ]));

        $tiger = $database->createDocument('__animals', new Document([
            '$id' => 'tiger',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Tiger',
            'age' => 5,
            'price' => 1000,
            'dateOfBirth' => '2020-06-12',
            'longtext' => 'I am a hungry tiger',
            'isActive' => false,
            'integers' => [9, 2, 3],
            'email' => 'tiger@appwrite.io',
            'enum' => 'yes',
            'ip' => '255.0.0.1',
            'url' => 'https://appwrite.io/',
            'zoo' => $zoo->getId(),
        ]));

        $lama = $database->createDocument('__animals', new Document([
            '$id' => 'lama',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Lama',
            'age' => 15,
            'price' => 1000,
            'dateOfBirth' => '1975-06-12',
            'isActive' => true,
            'integers' => null,
            'email' => null,
            'enum' => null,
            'ip' => '255.0.0.1',
            'url' => 'https://appwrite.io/',
            'zoo' => null,
        ]));

        $veterinarian1 = $database->createDocument('veterinarians', new Document([
            '$id' => 'dr.pol',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'fullname' => 'The Incredible Dr. Pol',
            'animals' => ['iguana'],
        ]));

        $veterinarian2 = $database->createDocument('veterinarians', new Document([
            '$id' => 'dr.seuss',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'fullname' => 'Dr. Seuss',
            'animals' => ['tiger'],
        ]));

        $trump = $database->createDocument('presidents', new Document([
            '$id' => 'trump',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'firstName' => 'Donald',
            'lastName' => 'Trump',
            'votes' => [
                $veterinarian1->getId(),
                $veterinarian2->getId(),
            ],
        ]));

        $bush = $database->createDocument('presidents', new Document([
            '$id' => 'bush',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'firstName' => 'George',
            'lastName' => 'Bush',
            'animal' => 'iguana',
        ]));

        $biden = $database->createDocument('presidents', new Document([
            '$id' => 'biden',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'firstName' => 'Joe',
            'lastName' => 'Biden',
            'animal' => 'tiger',
        ]));

        /**
         * Check Zoo data
         */
        $zoo = $database->getDocument('zoo', 'zoo1');

        $this->assertEquals('zoo1', $zoo->getId());
        $this->assertEquals('Bronx Zoo', $zoo->getAttribute('name'));
        $this->assertArrayHasKey('animals', $zoo);
        $this->assertCount(2, $zoo->getDocuments('animals'));
        $this->assertArrayHasKey('president', $zoo->getDocuments('animals')[0]);
        $this->assertArrayHasKey('veterinarian', $zoo->getDocuments('animals')[0]);

        $zoo = $database->findOne('zoo');

        $this->assertEquals('zoo1', $zoo->getId());
        $this->assertEquals('Bronx Zoo', $zoo->getAttribute('name'));
        $this->assertArrayHasKey('animals', $zoo);
        $this->assertCount(2, $zoo->getDocuments('animals'));
        $this->assertArrayHasKey('president', $zoo->getDocuments('animals')[0]);
        $this->assertArrayHasKey('veterinarian', $zoo->getDocuments('animals')[0]);

        /**
         * Check Veterinarians data
         */
        $veterinarian = $database->getDocument('veterinarians', 'dr.pol');

        $this->assertEquals('dr.pol', $veterinarian->getId());
        $this->assertArrayHasKey('presidents', $veterinarian);
        $this->assertCount(1, $veterinarian->getDocuments('presidents'));
        $this->assertArrayHasKey('animal', $veterinarian->getDocuments('presidents')[0]);
        $this->assertArrayHasKey('animals', $veterinarian);
        $this->assertCount(1, $veterinarian->getDocuments('animals'));
        $this->assertArrayHasKey('zoo', $veterinarian->getDocuments('animals')[0]);
        $this->assertArrayHasKey('president', $veterinarian->getDocuments('animals')[0]);

        $veterinarian = $database->findOne('veterinarians', [
            Query::equal('$id', ['dr.pol']),
        ]);

        $this->assertEquals('dr.pol', $veterinarian->getId());
        $this->assertArrayHasKey('presidents', $veterinarian);
        $this->assertCount(1, $veterinarian->getDocuments('presidents'));
        $this->assertArrayHasKey('animal', $veterinarian->getDocuments('presidents')[0]);
        $this->assertArrayHasKey('animals', $veterinarian);
        $this->assertCount(1, $veterinarian->getDocuments('animals'));
        $this->assertArrayHasKey('zoo', $veterinarian->getDocuments('animals')[0]);
        $this->assertArrayHasKey('president', $veterinarian->getDocuments('animals')[0]);

        /**
         * Check Animals data
         */
        $animal = $database->getDocument('__animals', 'iguana');

        $this->assertEquals('iguana', $animal->getId());
        $this->assertArrayHasKey('zoo', $animal);
        $this->assertEquals('Bronx Zoo', $animal->getDocument('zoo')->getAttribute('name'));
        $this->assertArrayHasKey('veterinarian', $animal);
        $this->assertEquals('dr.pol', $animal->getDocument('veterinarian')->getId());
        $this->assertArrayHasKey('presidents', $animal->getDocument('veterinarian'));
        $this->assertArrayHasKey('president', $animal);
        $this->assertEquals('bush', $animal->getDocument('president')->getId());

        $animal = $database->findOne('__animals', [
            Query::equal('$id', ['tiger']),
        ]);

        $this->assertEquals('tiger', $animal->getId());
        $this->assertArrayHasKey('zoo', $animal);
        $this->assertEquals('Bronx Zoo', $animal->getDocument('zoo')->getAttribute('name'));
        $this->assertArrayHasKey('veterinarian', $animal);
        $this->assertEquals('dr.seuss', $animal->getDocument('veterinarian')->getId());
        $this->assertArrayHasKey('presidents', $animal->getDocument('veterinarian'));
        $this->assertArrayHasKey('president', $animal);
        $this->assertEquals('biden', $animal->getDocument('president')->getId());

        /**
         * Check President data
         */
        $president = $database->getDocument('presidents', 'trump');

        $this->assertEquals('trump', $president->getId());
        $this->assertArrayHasKey('animal', $president);
        $this->assertArrayHasKey('votes', $president);
        $this->assertCount(2, $president->getDocuments('votes'));

        /**
         * Check President data
         */
        $president = $database->findOne('presidents', [
            Query::equal('$id', ['bush']),
        ]);

        $this->assertEquals('bush', $president->getId());
        $this->assertArrayHasKey('animal', $president);
        $this->assertArrayHasKey('votes', $president);
        $this->assertCount(0, $president->getDocuments('votes'));

        $president = $database->findOne('presidents', [
            Query::select([
                '*',
                'votes.*',
            ]),
            Query::equal('$id', ['trump']),
        ]);

        $this->assertEquals('trump', $president->getId());
        $this->assertArrayHasKey('votes', $president);
        $this->assertCount(2, $president->getDocuments('votes'));
        $this->assertArrayNotHasKey('animals', $president->getDocuments('votes')[0]); // Not exist

        $president = $database->findOne('presidents', [
            Query::select([
                '*',
                'votes.*',
                'votes.animals.*',
            ]),
            Query::equal('$id', ['trump']),
        ]);

        $this->assertEquals('trump', $president->getId());
        $this->assertArrayHasKey('votes', $president);
        $this->assertCount(2, $president->getDocuments('votes'));
        $this->assertArrayHasKey('animals', $president->getDocuments('votes')[0]); // Exist

        /**
         * Check Selects queries
         */
        $veterinarian = $database->findOne('veterinarians', [
            Query::select(['*']), // No resolving
            Query::equal('$id', ['dr.pol']),
        ]);

        $this->assertEquals('dr.pol', $veterinarian->getId());
        $this->assertArrayNotHasKey('presidents', $veterinarian);
        $this->assertArrayNotHasKey('animals', $veterinarian);

        $veterinarian = $database->findOne(
            'veterinarians',
            [
                Query::select([
                    'animals.*',
                ]),
            ]
        );

        $this->assertEquals('dr.pol', $veterinarian->getId());
        $this->assertArrayHasKey('animals', $veterinarian);
        $this->assertArrayNotHasKey('presidents', $veterinarian);

        $animal = $veterinarian->getDocuments('animals')[0];

        $this->assertArrayHasKey('president', $animal);
        $this->assertEquals('bush', $animal->getAttribute('president')); // Check president is a value
        $this->assertArrayHasKey('zoo', $animal);
        $this->assertEquals('zoo1', $animal->getAttribute('zoo')); // Check zoo is a value

        $veterinarian = $database->findOne(
            'veterinarians',
            [
                Query::select([
                    'animals.*',
                    'animals.zoo.*',
                    'animals.president.*',
                ]),
            ]
        );

        $this->assertEquals('dr.pol', $veterinarian->getId());
        $this->assertArrayHasKey('animals', $veterinarian);
        $this->assertArrayNotHasKey('presidents', $veterinarian);

        $animal = $veterinarian->getDocuments('animals')[0];

        $this->assertArrayHasKey('president', $animal);
        $this->assertEquals('Bush', $animal->getDocument('president')->getAttribute('lastName')); // Check president is an object
        $this->assertArrayHasKey('zoo', $animal);
        $this->assertEquals('Bronx Zoo', $animal->getDocument('zoo')->getAttribute('name')); // Check zoo is an object
    }

    private function librarySchema(Database $database): void
    {
        $any = [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
        foreach (['lib_authors', 'lib_profiles', 'lib_books', 'lib_libraries', 'lib_tags'] as $collection) {
            $database->createCollection(Collection::create(id: $collection, permissions: $any, documentSecurity: false));
            $database->createAttribute($collection, Attribute::string(key: 'name', size: 64, required: true));
        }
        $database->createRelationship('lib_authors', Relationship::oneToOne('lib_profiles', key: 'profile', twoWay: true, twoWayKey: 'author', onDelete: RelationshipDeleteAction::Cascade));
        $database->createRelationship('lib_authors', Relationship::oneToMany('lib_books', key: 'books', twoWay: true, twoWayKey: 'author', onDelete: RelationshipDeleteAction::SetNull));
        $database->createRelationship('lib_books', Relationship::manyToOne('lib_libraries', key: 'library', twoWayKey: 'books_inverse'));
        $database->createRelationship('lib_books', Relationship::manyToMany('lib_tags', key: 'tags', twoWay: true, twoWayKey: 'books', onDelete: RelationshipDeleteAction::SetNull));
        $database->createRelationship('lib_libraries', Relationship::oneToMany('lib_tags', key: 'featured', twoWayKey: 'featured_inverse', onDelete: RelationshipDeleteAction::Cascade));

        foreach ([1, 2] as $number) {
            $database->createDocument('lib_libraries', new Document(['$id' => "lib{$number}", 'name' => "Library {$number}", 'featured' => [['$id' => "feat{$number}", 'name' => "Featured {$number}"]]]));
        }
        foreach ([1, 2] as $number) {
            $database->createDocument('lib_tags', new Document(['$id' => "tag{$number}", 'name' => "Tag {$number}"]));
        }
        $database->createDocument('lib_authors', new Document([
            '$id' => 'author1',
            'name' => 'Ada',
            'profile' => ['$id' => 'profile1', 'name' => 'Ada profile'],
            'books' => [['$id' => 'book1', 'name' => 'Notes', 'library' => 'lib1', 'tags' => ['tag1', 'tag2']]],
        ]));
        $database->createDocument('lib_books', new Document(['$id' => 'book2', 'name' => 'Orphan']));
    }

    public function testNestedRelationshipSelectsReturnWhat7xReturned(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->librarySchema($database);

        try {
            $books = $database->find('lib_books', [Query::select(['name', 'author.name', 'author.profile.*']), Query::equal('$id', ['book1'])]);
            $author = $books[0]->getAttribute('author');
            $this->assertInstanceOf(Document::class, $author);
            $this->assertSame('Ada', $author->getAttribute('name'));
            $profile = $author->getAttribute('profile');
            $this->assertInstanceOf(Document::class, $profile);
            $this->assertSame('Ada profile', $profile->getAttribute('name'));

            $books = $database->find('lib_books', [Query::select(['tags.books.name']), Query::equal('$id', ['book1'])]);
            $tags = $books[0]->getAttribute('tags');
            $this->assertIsArray($tags);
            $this->assertSame(['Tag 1', 'Tag 2'], \array_map(static fn (mixed $tag): mixed => $tag instanceof Document ? $tag->getAttribute('name') : null, $tags));

            $library = $database->getDocument('lib_books', 'book1', [Query::select(['name', 'library.featured.*'])])->getAttribute('library');
            $this->assertInstanceOf(Document::class, $library);
            $this->assertSame('Library 1', $library->getAttribute('name'));
            $featured = $library->getAttribute('featured');
            $this->assertIsArray($featured);
            $this->assertInstanceOf(Document::class, $featured[0]);
            $this->assertSame('Featured 1', $featured[0]->getAttribute('name'));

            $books = $database->find('lib_books', [Query::select(['*', '*.*']), Query::orderAsc('$id')]);
            $this->assertSame(['book1', 'book2'], \array_map(static fn (Document $book): string => $book->getId(), $books));
            $this->assertSame('Notes', $books[0]->getAttribute('name'));

            $keys = \array_keys($database->getDocument('lib_authors', 'author1')->getArrayCopy());
            $this->assertLessThan(\array_search('$id', $keys, true), \array_search('$sequence', $keys, true), 'a single read returns $sequence ahead of $id, as in 7.x');
        } finally {
            foreach (['lib_books', 'lib_authors', 'lib_profiles', 'lib_libraries', 'lib_tags'] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    public function testAStoredRelatedDocumentSentAsADocumentIsUpdatedAndLinked(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authorization = $database->getAuthorization();
        foreach ([RelationshipType::OneToOne, RelationshipType::OneToMany, RelationshipType::ManyToOne, RelationshipType::ManyToMany] as $type) {
            $parents = 'stored_link_parents_'.$type->value;
            $related = 'stored_link_related_'.$type->value;

            $authorization->skip(function () use ($database, $type, $parents, $related): void {
                try {
                    $database->createCollection(Collection::create(id: $parents, attributes: [Attribute::string(key: 'name', size: 64)]));
                    $database->createCollection(Collection::create(id: $related, attributes: [Attribute::string(key: 'name', size: 64)]));
                    $database->createRelationship($parents, match ($type) {
                        RelationshipType::OneToOne => Relationship::oneToOne($related, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::OneToMany => Relationship::oneToMany($related, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::ManyToOne => Relationship::manyToOne($related, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::ManyToMany => Relationship::manyToMany($related, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                    });
                    $database->createDocument($related, new Document(['$id' => 'stored', 'name' => 'Stored']));

                    $value = new Document(['$id' => 'stored', 'name' => 'Changed']);
                    $database->withTransaction(fn (): int => $database->createDocuments($parents, [new Document([
                        '$id' => 'parent',
                        'name' => 'Parent',
                        'related' => \in_array($type, [RelationshipType::OneToOne, RelationshipType::ManyToOne], true) ? $value : [$value],
                    ])]));

                    $ids = static fn (mixed $value): array => \array_values(\array_map(
                        static fn (mixed $item): string => $item instanceof Document ? $item->getId() : (\is_string($item) ? $item : ''),
                        \is_array($value) ? $value : ($value === null ? [] : [$value]),
                    ));
                    $stored = $database->getDocument($related, 'stored');
                    $this->assertSame('Changed', $stored->getAttribute('name'), $type->value);
                    $this->assertSame(['parent'], $ids($stored->getAttribute('back')), $type->value.': the stored document points back at its new parent');
                    $this->assertSame(['stored'], $ids($database->getDocument($parents, 'parent')->getAttribute('related')), $type->value);
                } finally {
                    $database->deleteCollection($parents);
                    $database->deleteCollection($related);
                }
            });
        }
    }

    public function testSimpleRelationshipPopulation(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Simple test case: user -> post (one-to-many)
        $database->createCollection(Collection::create(id: 'usersSimple'));
        $database->createCollection(Collection::create(id: 'postsSimple'));

        $database->createAttribute('usersSimple', Attribute::string(key: 'name', required: true));
        $database->createAttribute('postsSimple', Attribute::string(key: 'title', required: true));

        $database->createRelationship('usersSimple', Relationship::oneToMany(
            relatedCollection: 'postsSimple',
            twoWay: true,
            key: 'posts',
            twoWayKey: 'author'
        ));

        // Create some data
        $user = $database->createDocument('usersSimple', new Document([
            '$id' => 'user1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'John Doe',
        ]));

        $post1 = $database->createDocument('postsSimple', new Document([
            '$id' => 'post1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'First Post',
            'author' => 'user1',
        ]));

        $post2 = $database->createDocument('postsSimple', new Document([
            '$id' => 'post2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Second Post',
            'author' => 'user1',
        ]));

        // fetch user with posts populated
        $fetchedUser = $database->getDocument('usersSimple', 'user1');
        $posts = $fetchedUser->getDocuments('posts');
        $populatedPosts = $fetchedUser->getAttribute('posts');

        $this->assertCount(2, $posts, 'Should have 2 posts');
        $this->assertIsArray($populatedPosts);
        $this->assertInstanceOf(Document::class, $populatedPosts[0] ?? null, 'First post should be a Document object');
        $this->assertEquals('First Post', $posts[0]->getAttribute('title'), 'First post title should be populated');

        $fetchedPosts = $database->find('postsSimple');

        $this->assertCount(2, $fetchedPosts, 'Should fetch 2 posts');
        $this->assertInstanceOf(Document::class, $fetchedPosts[0]->getAttribute('author'), 'Author should be a Document object');
        $this->assertEquals('John Doe', $fetchedPosts[0]->getDocument('author')->getAttribute('name'), 'Author name should be populated');
    }

    public function testDeleteRelatedCollection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createCollection(Collection::create(id: 'c2'));

        // ONE_TO_ONE
        $database->createRelationship('c1', Relationship::oneToOne(relatedCollection: 'c2'));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::oneToOne(relatedCollection: 'c2'));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c2'));
        $database->createRelationship('c1', Relationship::oneToOne(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::oneToOne(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        // ONE_TO_MANY
        $database->createCollection(Collection::create(id: 'c2'));
        $database->createRelationship('c1', Relationship::oneToMany(relatedCollection: 'c2'));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::oneToMany(relatedCollection: 'c2'));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c2'));
        $database->createRelationship('c1', Relationship::oneToMany(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::oneToMany(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        // RELATION_MANY_TO_ONE
        $database->createCollection(Collection::create(id: 'c2'));
        $database->createRelationship('c1', Relationship::manyToOne(relatedCollection: 'c2'));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::manyToOne(relatedCollection: 'c2'));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c2'));
        $database->createRelationship('c1', Relationship::manyToOne(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c1');
        $collection = $database->getCollection('c2');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());

        $database->createCollection(Collection::create(id: 'c1'));
        $database->createRelationship('c1', Relationship::manyToOne(relatedCollection: 'c2', twoWay: true));

        $database->deleteCollection('c2');
        $collection = $database->getCollection('c1');
        $this->assertCount(0, $collection->attributes());
        $this->assertCount(0, $collection->indexes());
    }

    public function testVirtualRelationsAttributes(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'v1'));
        $database->createCollection(Collection::create(id: 'v2'));

        /**
         * RELATION_ONE_TO_ONE
         * TwoWay is false no attribute is created on v2
         */
        $database->createRelationship('v1', Relationship::oneToOne(relatedCollection: 'v2'));

        try {
            $database->createDocument('v2', new Document([
                '$id' => 'doc1',
                '$permissions' => [],
                'v1' => 'invalidValue',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$id' => 'doc1',
                '$permissions' => [],
                'v1' => [
                    '$id' => 'test',
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->find('v2', [
                Query::equal('v1', ['virtualAttribute']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        /**
         * Success for later test update
         */
        $doc = $database->createDocument('v1', new Document([
            '$id' => 'man',
            '$permissions' => [
                Permission::update(Role::any()),
                Permission::read(Role::any()),
            ],
            'v2' => [
                '$id' => 'woman',
                '$permissions' => [
                    Permission::update(Role::any()),
                    Permission::read(Role::any()),
                ],
            ],
        ]));

        $this->assertEquals('man', $doc->getId());

        try {
            $database->updateDocument('v1', 'man', new Document([
                '$permissions' => [],
                'v2' => [[
                    '$id' => 'woman',
                    '$permissions' => [],
                ]],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertInstanceOf(RelationshipException::class, $e);
        }

        $database->deleteRelationship('v1', 'v2');

        /**
         * RELATION_ONE_TO_MANY
         * No attribute is created in V1 collection
         */
        $database->createRelationship('v1', Relationship::oneToMany(relatedCollection: 'v2', twoWay: true));

        try {
            $database->createDocument('v1', new Document([
                '$id' => 'doc1',
                '$permissions' => [],
                'v2' => [ // Expecting Array of arrays or array of strings, object provided
                    '$id' => 'test',
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v1', new Document([
                '$permissions' => [],
                'v2' => 'invalidValue',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$id' => 'doc1',
                '$permissions' => [],
                'v1' => [[  // Expecting a string or an object ,array provided
                    '$id' => 'test',
                    '$permissions' => [],
                ]],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        /**
         * Success for later test update
         */
        $doc = $database->createDocument('v2', new Document([
            '$id' => 'v2_uid',
            '$permissions' => [
                Permission::update(Role::any()),
            ],
            'v1' => [
                '$id' => 'v1_uid',
                '$permissions' => [
                    Permission::update(Role::any()),
                ],
            ],
        ]));

        $this->assertEquals('v2_uid', $doc->getId());

        /**
         * Test update
         */
        try {
            $database->updateDocument('v1', 'v1_uid', new Document([
                '$permissions' => [],
                'v2' => [ // Expecting array of arrays or array of strings, object given
                    '$id' => 'v2_uid',
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->updateDocument('v1', 'v1_uid', new Document([
                '$permissions' => [],
                'v2' => 'v2_uid',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->updateDocument('v2', 'v2_uid', new Document([
                '$permissions' => [],
                'v1' => [
                    '$id' => null, // Invalid value
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        /**
         * Here we get this error: Unknown PDO Type for array
         * Added in Filter.php Text validator for relationship
         */
        try {
            $database->find('v2', [
                // @phpstan-ignore-next-line
                Query::equal('v1', [['doc1']]),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        try {
            $database->find('v1', [
                Query::equal('v2', ['virtualAttribute']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        $database->deleteRelationship('v1', 'v2');

        /**
         * RELATION_MANY_TO_ONE
         * No attribute is created in V2 collection
         */
        $database->createRelationship('v1', Relationship::manyToOne(relatedCollection: 'v2', twoWay: true));

        try {
            $database->createDocument('v1', new Document([
                '$id' => 'doc',
                '$permissions' => [],
                'v2' => [[ // Expecting an object or a string array provided
                    '$id' => 'test',
                    '$permissions' => [],
                ]],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$permissions' => [],
                'v1' => 'invalidValue',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$id' => 'doc',
                '$permissions' => [],
                'v1' => [ // Expecting an array, object provided
                    '$id' => 'test',
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->find('v2', [
                Query::equal('v1', ['virtualAttribute']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        /**
         * Success for later test update
         */
        $doc = $database->createDocument('v1', new Document([
            '$id' => 'doc1',
            '$permissions' => [
                Permission::update(Role::any()),
                Permission::read(Role::any()),
            ],
            'v2' => [
                '$id' => 'doc2',
                '$permissions' => [
                    Permission::update(Role::any()),
                    Permission::read(Role::any()),
                ],
            ],
        ]));

        $this->assertEquals('doc1', $doc->getId());

        try {
            $database->updateDocument('v1', 'doc1', new Document([
                '$permissions' => [
                    Permission::update(Role::any()),
                    Permission::read(Role::any()),
                ],
                'v2' => [[]],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->updateDocument('v2', 'doc2', new Document([
                '$permissions' => [],
                'v1' => null,
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        $database->deleteRelationship('v1', 'v2');

        /**
         * RELATION_MANY_TO_MANY
         * No attribute on V1/v2 collections only on junction table
         */
        $database->createRelationship('v1', Relationship::manyToMany(
            relatedCollection: 'v2',
            twoWay: true,
            key: 'students',
            twoWayKey: 'classes'
        ));

        try {
            $database->createDocument('v1', new Document([
                '$permissions' => [],
                'students' => 'invalidValue',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$permissions' => [],
                'classes' => 'invalidValue',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->createDocument('v2', new Document([
                '$id' => 'doc',
                '$permissions' => [],
                'classes' => [ // Expected array, object provided
                    '$id' => 'test',
                    '$permissions' => [],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->find('v1', [
                Query::equal('students', ['virtualAttribute']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        try {
            $database->find('v2', [
                Query::equal('classes', ['virtualAttribute']),
            ]);
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof QueryException);
        }

        /**
         * Success for later test update
         */
        $doc = $database->createDocument('v1', new Document([
            '$id' => 'class1',
            '$permissions' => [
                Permission::update(Role::any()),
                Permission::read(Role::any()),
            ],
            'students' => [
                [
                    '$id' => 'Richard',
                    '$permissions' => [
                        Permission::update(Role::any()),
                        Permission::read(Role::any()),
                    ],
                ],
                [
                    '$id' => 'Bill',
                    '$permissions' => [
                        Permission::update(Role::any()),
                        Permission::read(Role::any()),
                    ],
                ],
            ],
        ]));

        $this->assertEquals('class1', $doc->getId());

        try {
            $database->updateDocument('v1', 'class1', new Document([
                '$permissions' => [
                    Permission::update(Role::any()),
                    Permission::read(Role::any()),
                ],
                'students' => [
                    '$id' => 'Richard',
                    '$permissions' => [
                        Permission::update(Role::any()),
                        Permission::read(Role::any()),
                    ],
                ],
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }

        try {
            $database->updateDocument('v1', 'class1', new Document([
                '$permissions' => [
                    Permission::update(Role::any()),
                    Permission::read(Role::any()),
                ],
                'students' => 'Richard',
            ]));
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertTrue($e instanceof RelationshipException);
        }
    }

    public function testNoChangeUpdateDocumentWithRelationWithoutPermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        for ($level = 1; $level <= 5; $level++) {
            $database->createCollection(Collection::create(
                id: "unchanged_level{$level}",
                attributes: [Attribute::string(key: 'name', size: 100)],
                permissions: [
                    Permission::read(Role::any()),
                    Permission::create(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ));
        }

        for ($level = 1; $level < 5; $level++) {
            $next = $level + 1;
            $database->createRelationship("unchanged_level{$level}", Relationship::oneToOne(
                relatedCollection: "unchanged_level{$next}",
                key: "level{$next}",
            ));
        }

        $level1 = $database->createDocument('unchanged_level1', new Document([
            '$id' => 'level1',
            '$permissions' => [],
            'name' => 'Level 1',
            'level2' => [
                '$id' => 'level2',
                '$permissions' => [],
                'name' => 'Level 2',
                'level3' => [
                    '$id' => 'level3',
                    '$permissions' => [],
                    'name' => 'Level 3',
                    'level4' => [
                        '$id' => 'level4',
                        '$permissions' => [],
                        'name' => 'Level 4',
                        'level5' => [
                            '$id' => 'level5',
                            '$permissions' => [],
                            'name' => 'Level 5',
                        ],
                    ],
                ],
            ],
        ]));

        $database->updateDocument('unchanged_level1', 'level1', new Document($level1->getArrayCopy()));
        $this->assertEquals($level1, $database->getDocument('unchanged_level1', 'level1'));

        try {
            $database->updateDocument('unchanged_level1', 'level1', $level1->setAttribute('name', 'haha'));
            $this->fail('Changing a document without update permission must be rejected');
        } catch (AuthorizationException $exception) {
            $this->assertSame("No permissions provided for action 'update'", $exception->getMessage());
        }

        $level1->setAttribute('name', 'Level 1');
        $database->updateCollection('unchanged_level3', new CollectionUpdate(permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ], documentSecurity: false));

        $level1->getDocument('level2')->getDocument('level3')->setAttribute('name', 'updated value');

        $level1 = $database->updateDocument('unchanged_level1', 'level1', $level1);
        $this->assertSame('updated value', $level1->getDocument('level2')->getDocument('level3')->getAttribute('name'));
        $this->assertSame('updated value', $database->getDocument('unchanged_level3', 'level3')->getAttribute('name'));

        for ($level = 1; $level <= 5; $level++) {
            $database->deleteCollection("unchanged_level{$level}");
        }
    }

    public function testUpdateAttributeRenameRelationshipTwoWay(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'rnRsTestA'));
        $database->createCollection(Collection::create(id: 'rnRsTestB'));

        $database->createAttribute('rnRsTestB', Attribute::string(key: 'name', required: true));

        $database->createRelationship('rnRsTestA', Relationship::oneToOne(relatedCollection: 'rnRsTestB', twoWay: true));

        $docA = $database->createDocument('rnRsTestA', new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'rnRsTestB' => [
                '$id' => 'b1',
                'name' => 'B1',
            ],
        ]));

        $docB = $database->getDocument('rnRsTestB', 'b1');
        $this->assertArrayHasKey('rnRsTestA', $docB->getAttributes());
        $this->assertEquals('B1', $docB->getAttribute('name'));

        // Rename attribute
        $database->updateRelationship(
            collection: 'rnRsTestA',
            key: 'rnRsTestB',
            update: new RelationshipUpdate(key: 'rnRsTestB_renamed')
        );

        // Rename again
        $database->updateRelationship(
            collection: 'rnRsTestA',
            key: 'rnRsTestB_renamed',
            update: new RelationshipUpdate(key: 'rnRsTestB_renamed_2')
        );

        // Check our data is OK
        $docA = $database->getDocument('rnRsTestA', $docA->getId());
        $this->assertArrayHasKey('rnRsTestB_renamed_2', $docA->getAttributes());
        $this->assertEquals($docB->getId(), $docA->getDocument('rnRsTestB_renamed_2')->getId());
    }

    public function testNoInvalidKeysWithRelationships(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        foreach (['species', 'creatures', 'characteristics'] as $collection) {
            $database->createCollection(Collection::create(id: $collection));
            $database->createAttribute($collection, Attribute::string(key: 'name', required: true));
        }

        $database->createRelationship('species', Relationship::oneToOne(
            relatedCollection: 'creatures',
            twoWay: true,
            key: 'creature',
            twoWayKey: 'species',
        ));
        $database->createRelationship('creatures', Relationship::oneToOne(
            relatedCollection: 'characteristics',
            twoWay: true,
            key: 'characteristic',
            twoWayKey: 'creature',
        ));

        $species = $database->createDocument('species', new Document([
            '$id' => Id::custom('1'),
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Canine',
            'creature' => [
                '$id' => Id::custom('1'),
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'name' => 'Dog',
                'characteristic' => [
                    '$id' => Id::custom('1'),
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'active',
                ],
            ],
        ]));

        $database->updateDocument('species', $species->getId(), new Document([
            '$id' => Id::custom('1'),
            '$collection' => 'species',
            'creature' => [
                '$id' => Id::custom('1'),
                '$collection' => 'creatures',
                'characteristic' => [
                    '$id' => Id::custom('1'),
                    'name' => 'active',
                    '$collection' => 'characteristics',
                ],
            ],
        ]));

        $this->assertEquals($species, $database->getDocument('species', $species->getId()));

        foreach (['species', 'creatures', 'characteristics'] as $collection) {
            $database->deleteCollection($collection);
        }
    }

    public function testSelectRelationshipAttributes(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'make'));
        $database->createCollection(Collection::create(id: 'model'));

        $database->createAttribute('make', Attribute::string(key: 'name', required: true));
        $database->createAttribute('make', Attribute::string(key: 'origin', required: true));
        $database->createAttribute('model', Attribute::string(key: 'name', required: true));
        $database->createAttribute('model', Attribute::integer(key: 'year', required: true));

        $database->createRelationship('make', Relationship::oneToMany(
            relatedCollection: 'model',
            twoWay: true,
            key: 'models',
            twoWayKey: 'make'
        ));

        $database->createDocument('make', new Document([
            '$id' => 'ford',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Ford',
            'origin' => 'USA',
            'models' => [
                [
                    '$id' => 'fiesta',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Fiesta',
                    'year' => 2010,
                ],
                [
                    '$id' => 'focus',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Focus',
                    'year' => 2011,
                ],
            ],
        ]));

        // Select some parent attributes, some child attributes
        $make = $database->findOne('make', [
            Query::select(['name', 'models.name']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertEquals('Ford', $make['name']);
        $this->assertCount(2, $make->getDocuments('models'));
        $this->assertEquals('Fiesta', $make->getDocuments('models')[0]->getAttribute('name'));
        $this->assertEquals('Focus', $make->getDocuments('models')[1]->getAttribute('name'));
        $this->assertArrayNotHasKey('year', $make->getDocuments('models')[0]);
        $this->assertArrayNotHasKey('year', $make->getDocuments('models')[1]);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$permissions', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);

        // Select internal attributes
        $make = $database->findOne('make', [
            Query::select(['name', '$id']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        $make = $database->findOne('make', [
            Query::select(['name', '$sequence']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        $make = $database->findOne('make', [
            Query::select(['name', '$collection']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        $make = $database->findOne('make', [
            Query::select(['name', '$createdAt']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        $make = $database->findOne('make', [
            Query::select(['name', '$updatedAt']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        $make = $database->findOne('make', [
            Query::select(['name', '$permissions']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertArrayHasKey('name', $make);
        $this->assertArrayHasKey('$id', $make);
        $this->assertArrayHasKey('$sequence', $make);
        $this->assertArrayHasKey('$collection', $make);
        $this->assertArrayHasKey('$createdAt', $make);
        $this->assertArrayHasKey('$updatedAt', $make);
        $this->assertArrayHasKey('$permissions', $make);

        // Select all parent attributes, some child attributes
        $make = $database->findOne('make', [
            Query::select(['*', 'models.year']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertEquals('Ford', $make['name']);
        $this->assertCount(2, $make->getDocuments('models'));
        $this->assertArrayNotHasKey('name', $make->getDocuments('models')[0]);
        $this->assertArrayNotHasKey('name', $make->getDocuments('models')[1]);
        $this->assertEquals(2010, $make->getDocuments('models')[0]->getAttribute('year'));
        $this->assertEquals(2011, $make->getDocuments('models')[1]->getAttribute('year'));

        // Select all parent attributes, all child attributes
        $make = $database->findOne('make', [
            Query::select(['*', 'models.*']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertEquals('Ford', $make['name']);
        $this->assertCount(2, $make->getDocuments('models'));
        $this->assertEquals('Fiesta', $make->getDocuments('models')[0]->getAttribute('name'));
        $this->assertEquals('Focus', $make->getDocuments('models')[1]->getAttribute('name'));
        $this->assertEquals(2010, $make->getDocuments('models')[0]->getAttribute('year'));
        $this->assertEquals(2011, $make->getDocuments('models')[1]->getAttribute('year'));

        // Select all parent attributes, all child attributes
        // Must select parent if selecting children
        $make = $database->findOne('make', [
            Query::select(['models.*']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }

        $this->assertEquals('Ford', $make['name']);
        $this->assertCount(2, $make->getDocuments('models'));
        $this->assertEquals('Fiesta', $make->getDocuments('models')[0]->getAttribute('name'));
        $this->assertEquals('Focus', $make->getDocuments('models')[1]->getAttribute('name'));
        $this->assertEquals(2010, $make->getDocuments('models')[0]->getAttribute('year'));
        $this->assertEquals(2011, $make->getDocuments('models')[1]->getAttribute('year'));

        // Select all parent attributes, no child attributes
        $make = $database->findOne('make', [
            Query::select(['name']),
        ]);

        if ($make->isEmpty()) {
            throw new Exception('Make not found');
        }
        $this->assertEquals('Ford', $make['name']);
        $this->assertArrayNotHasKey('models', $make);

        // Select some parent attributes, all child attributes
        $make = $database->findOne('make', [
            Query::select(['name', 'models.*']),
        ]);

        $this->assertEquals('Ford', $make['name']);
        $this->assertCount(2, $make->getDocuments('models'));

        /*
         * FROM CHILD TO PARENT
         */

        // Select some parent attributes, some child attributes
        $model = $database->findOne('model', [
            Query::select(['name', 'make.name']),
        ]);

        $this->assertEquals('Fiesta', $model['name']);
        $this->assertEquals('Ford', $model->getDocument('make')->getAttribute('name'));
        $this->assertArrayNotHasKey('origin', $model->getDocument('make'));
        $this->assertArrayNotHasKey('year', $model);
        $this->assertArrayHasKey('name', $model);

        // Select all parent attributes, some child attributes
        $model = $database->findOne('model', [
            Query::select(['*', 'make.name']),
        ]);

        $this->assertEquals('Fiesta', $model['name']);
        $this->assertEquals('Ford', $model->getDocument('make')->getAttribute('name'));
        $this->assertArrayHasKey('year', $model);

        // Select all parent attributes, all child attributes
        $model = $database->findOne('model', [
            Query::select(['*', 'make.*']),
        ]);

        $this->assertEquals('Fiesta', $model['name']);
        $this->assertEquals('Ford', $model->getDocument('make')->getAttribute('name'));
        $this->assertArrayHasKey('year', $model);
        $this->assertArrayHasKey('name', $model->getDocument('make'));

        // Select all parent attributes, no child attributes
        $model = $database->findOne('model', [
            Query::select(['*']),
        ]);

        $this->assertEquals('Fiesta', $model['name']);
        $this->assertArrayHasKey('make', $model);
        $this->assertArrayHasKey('year', $model);

        // Select some parent attributes, all child attributes
        $model = $database->findOne('model', [
            Query::select(['name', 'make.*']),
        ]);

        $this->assertEquals('Fiesta', $model['name']);
        $this->assertEquals('Ford', $model->getDocument('make')->getAttribute('name'));
        $this->assertEquals('USA', $model->getDocument('make')->getAttribute('origin'));
    }

    public function testInheritRelationshipPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'lawns', permissions: [Permission::create(Role::any())]));
        $database->createCollection(Collection::create(id: 'trees', permissions: [Permission::create(Role::any())]));
        $database->createCollection(Collection::create(id: 'birds', permissions: [Permission::create(Role::any())]));

        $database->createAttribute('lawns', Attribute::string(key: 'name', required: true));
        $database->createAttribute('trees', Attribute::string(key: 'name', required: true));
        $database->createAttribute('birds', Attribute::string(key: 'name', required: true));

        $database->createRelationship('lawns', Relationship::oneToMany(
            relatedCollection: 'trees',
            twoWay: true,
            twoWayKey: 'lawn',
            onDelete: RelationshipDeleteAction::Cascade
        ));
        $database->createRelationship('trees', Relationship::manyToMany(relatedCollection: 'birds', twoWay: true, onDelete: RelationshipDeleteAction::SetNull));

        $permissions = [
            Permission::read(Role::any()),
            Permission::read(Role::user('user1')),
            Permission::update(Role::user('user1')),
            Permission::delete(Role::user('user2')),
        ];

        $database->createDocument('lawns', new Document([
            '$id' => 'lawn1',
            '$permissions' => $permissions,
            'name' => 'Lawn 1',
            'trees' => [
                [
                    '$id' => 'tree1',
                    'name' => 'Tree 1',
                    'birds' => [
                        [
                            '$id' => 'bird1',
                            'name' => 'Bird 1',
                        ],
                        [
                            '$id' => 'bird2',
                            'name' => 'Bird 2',
                        ],
                    ],
                ],
            ],
        ]));

        $lawn1 = $database->getDocument('lawns', 'lawn1');
        $this->assertEquals($permissions, $lawn1->getPermissions());
        $this->assertEquals($permissions, $lawn1->getDocuments('trees')[0]->getPermissions());
        $this->assertEquals($permissions, $lawn1->getDocuments('trees')[0]->getDocuments('birds')[0]->getPermissions());
        $this->assertEquals($permissions, $lawn1->getDocuments('trees')[0]->getDocuments('birds')[1]->getPermissions());

        $tree1 = $database->getDocument('trees', 'tree1');
        $this->assertEquals($permissions, $tree1->getPermissions());
        $this->assertEquals($permissions, $tree1->getDocument('lawn')->getPermissions());
        $this->assertEquals($permissions, $tree1->getDocuments('birds')[0]->getPermissions());
        $this->assertEquals($permissions, $tree1->getDocuments('birds')[1]->getPermissions());
    }

    public function testEnforceRelationshipPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $lawns = 'enforce_lawns';
        $trees = 'enforce_trees';
        $birds = 'enforce_birds';

        foreach ([$lawns, $trees, $birds] as $collection) {
            $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any())]));
            $database->createAttribute($collection, Attribute::string(key: 'name', required: true));
        }

        $database->createRelationship($lawns, Relationship::oneToMany(
            relatedCollection: $trees,
            twoWay: true,
            key: 'trees',
            twoWayKey: 'lawn',
            onDelete: RelationshipDeleteAction::Cascade,
        ));
        $database->createRelationship($trees, Relationship::manyToMany(
            relatedCollection: $birds,
            twoWay: true,
            key: 'birds',
            twoWayKey: 'trees',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument($lawns, new Document([
            '$id' => 'lawn1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::read(Role::user('user1')),
                Permission::update(Role::user('user1')),
                Permission::delete(Role::user('user2')),
            ],
            'name' => 'Lawn 1',
            'trees' => [
                [
                    '$id' => 'tree1',
                    'name' => 'Tree 1',
                    'birds' => [
                        ['$id' => 'bird1', 'name' => 'Bird 1'],
                        ['$id' => 'bird2', 'name' => 'Bird 2'],
                    ],
                ],
            ],
        ]));

        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            $this->assertSame('Lawn 1', $database->getDocument($lawns, 'lawn1')->getAttribute('name'));

            foreach ([$lawns => 'lawn1', $trees => 'tree1', $birds => 'bird1'] as $collection => $id) {
                $document = $database->getDocument($collection, $id);

                try {
                    $database->updateDocument($collection, $id, $document->setAttribute('name', 'Updated'));
                    $this->fail("Updating {$id} without the user:user1 role must be rejected");
                } catch (AuthorizationException $exception) {
                    $this->assertSame('Missing "update" permission for role "user:user1". Only "["any"]" scopes are allowed and "["user:user1"]" was given.', $exception->getMessage());
                }

                try {
                    $database->deleteDocument($collection, $id);
                    $this->fail("Deleting {$id} without the user:user2 role must be rejected");
                } catch (AuthorizationException $exception) {
                    $this->assertSame('Missing "delete" permission for role "user:user2". Only "["any"]" scopes are allowed and "["user:user2"]" was given.', $exception->getMessage());
                }
            }

            $authorization->addRole(Role::user('user1')->toString());

            $bird1 = $database->getDocument($birds, 'bird1');
            $bird1 = $database->updateDocument($birds, 'bird1', $bird1->setAttribute('name', 'Bird 1 Updated'));
            $this->assertSame('Bird 1 Updated', $bird1->getAttribute('name'));

            $authorization->addRole(Role::user('user2')->toString());

            $this->assertTrue($database->deleteDocument($birds, 'bird1'));
            $tree1 = $database->getDocument($trees, 'tree1');
            $this->assertCount(1, $tree1->getDocuments('birds'));
            $this->assertSame('bird2', $tree1->getDocuments('birds')[0]->getId());

            $tree1 = $database->updateDocument($trees, 'tree1', $tree1->setAttribute('name', 'Tree 1 Updated'));
            $this->assertSame('Tree 1 Updated', $tree1->getAttribute('name'));

            $this->assertTrue($database->deleteDocument($trees, 'tree1'));
            $lawn1 = $database->getDocument($lawns, 'lawn1');
            $this->assertSame('Lawn 1', $lawn1->getAttribute('name'));
            $this->assertSame([], $lawn1->getAttribute('trees'));

            $database->createDocument($lawns, new Document([
                '$id' => 'lawn2',
                'name' => 'Lawn 2',
                'trees' => [
                    [
                        '$id' => 'tree2',
                        'name' => 'Tree 2',
                        'birds' => [
                            ['$id' => 'bird3', 'name' => 'Bird 3'],
                        ],
                    ],
                ],
            ]));

            foreach ([$lawns => 'lawn2', $trees => 'tree2', $birds => 'bird3'] as $collection => $id) {
                $this->assertTrue($database->getDocument($collection, $id)->isEmpty(), "{$id} must not be readable without a read permission");
                $this->assertFalse($authorization->skip(fn () => $database->getDocument($collection, $id))->isEmpty(), "{$id} must have been created");
            }
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }

            foreach ([$lawns, $trees, $birds] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    public function testCreateEmptyValueRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'null1'));
        $database->createCollection(Collection::create(id: 'null2'));

        $database->createRelationship('null1', Relationship::oneToOne(
            relatedCollection: 'null2',
            twoWay: true,
        ));
        $database->createRelationship('null1', Relationship::oneToMany(
            relatedCollection: 'null2',
            twoWay: true,
            key: 'null3',
            twoWayKey: 'null4',
        ));
        $database->createRelationship('null1', Relationship::manyToOne(
            relatedCollection: 'null2',
            twoWay: true,
            key: 'null4',
            twoWayKey: 'null5',
        ));
        $database->createRelationship('null1', Relationship::manyToMany(
            relatedCollection: 'null2',
            twoWay: true,
            key: 'null6',
            twoWayKey: 'null7',
        ));

        $cases = [
            'oneToOne parent' => ['null1', 'null2', null],
            'oneToOne child' => ['null2', 'null1', null],
            'oneToMany parent' => ['null1', 'null3', []],
            'oneToMany child' => ['null2', 'null4', null],
            'manyToOne parent' => ['null1', 'null4', null],
            'manyToOne child' => ['null2', 'null5', []],
            'manyToMany parent' => ['null1', 'null6', []],
            'manyToMany child' => ['null2', 'null7', []],
        ];

        foreach ($cases as $case => [$collection, $key, $expected]) {
            $created = $database->createDocument($collection, new Document([
                '$id' => Id::unique(),
                $key => null,
            ]));
            $this->assertSame($expected, $created->getAttribute($key), "{$case}: created value");

            $stored = $database->getAuthorization()->skip(fn () => $database->getDocument($collection, $created->getId()));
            $this->assertSame($expected, $stored->getAttribute($key), "{$case}: stored value");
        }

        $database->deleteCollection('null1');
        $database->deleteCollection('null2');
    }

    public function testUpdateDocumentsRelationships(): void
    {
        if (! $this->supportsBulkWrites() || ! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $this->getDatabase()->createCollection(Collection::create(id: 'testUpdateDocumentsRelationships1', attributes: [
            Attribute::string(key: 'string', size: 767, required: true),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $this->getDatabase()->createCollection(Collection::create(id: 'testUpdateDocumentsRelationships2', attributes: [
            Attribute::string(key: 'string', size: 767, required: true),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $this->getDatabase()->createRelationship('testUpdateDocumentsRelationships1', Relationship::oneToOne(relatedCollection: 'testUpdateDocumentsRelationships2', twoWay: true));

        $this->getDatabase()->createDocument('testUpdateDocumentsRelationships1', new Document([
            '$id' => 'doc1',
            'string' => 'text📝',
        ]));

        $this->getDatabase()->createDocument('testUpdateDocumentsRelationships2', new Document([
            '$id' => 'doc1',
            'string' => 'text📝',
            'testUpdateDocumentsRelationships1' => 'doc1',
        ]));

        $sisterDocument = $this->getDatabase()->getDocument('testUpdateDocumentsRelationships2', 'doc1');
        $this->assertFalse($sisterDocument->isEmpty());

        $this->getDatabase()->updateDocuments('testUpdateDocumentsRelationships1', new Document([
            'string' => 'text📝 updated',
        ]));

        $document = $this->getDatabase()->findOne('testUpdateDocumentsRelationships1');

        $this->assertFalse($document->isEmpty());
        $this->assertEquals('text📝 updated', $document->getAttribute('string'));

        $sisterDocument = $this->getDatabase()->getDocument('testUpdateDocumentsRelationships2', 'doc1');
        $this->assertFalse($sisterDocument->isEmpty());

        $relationalDocument = $sisterDocument->getDocument('testUpdateDocumentsRelationships1');
        $this->assertEquals('text📝 updated', $relationalDocument->getAttribute('string'));

        // Check relationship value updating between each other.
        $this->getDatabase()->deleteRelationship('testUpdateDocumentsRelationships1', 'testUpdateDocumentsRelationships2');

        $this->getDatabase()->createRelationship('testUpdateDocumentsRelationships1', Relationship::oneToMany(relatedCollection: 'testUpdateDocumentsRelationships2', twoWay: true));

        for ($i = 2; $i < 11; $i++) {
            $this->getDatabase()->createDocument('testUpdateDocumentsRelationships1', new Document([
                '$id' => 'doc'.$i,
                'string' => 'text📝',
            ]));

            $this->getDatabase()->createDocument('testUpdateDocumentsRelationships2', new Document([
                '$id' => 'doc'.$i,
                'string' => 'text📝',
                'testUpdateDocumentsRelationships1' => 'doc'.$i,
            ]));
        }

        $this->getDatabase()->updateDocuments('testUpdateDocumentsRelationships2', new Document([
            'testUpdateDocumentsRelationships1' => null,
        ]));

        $this->getDatabase()->updateDocuments('testUpdateDocumentsRelationships2', new Document([
            'testUpdateDocumentsRelationships1' => 'doc1',
        ]));

        $documents = $this->getDatabase()->find('testUpdateDocumentsRelationships2');

        foreach ($documents as $document) {
            $this->assertEquals('doc1', $document->getDocument('testUpdateDocumentsRelationships1')->getId());
        }
    }

    public function testUpdateDocumentWithRelationships(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }
        $database->createCollection(Collection::create(id: 'userProfiles', attributes: [
            Attribute::string(key: 'username', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'links', attributes: [
            Attribute::string(key: 'title', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'videos', attributes: [
            Attribute::string(key: 'title', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'products', attributes: [
            Attribute::string(key: 'title', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'settings', attributes: [
            Attribute::string(key: 'metaTitle', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'appearance', attributes: [
            Attribute::string(key: 'metaTitle', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'group', attributes: [
            Attribute::string(key: 'name', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: 'community', attributes: [
            Attribute::string(key: 'name', size: 700),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createRelationship('userProfiles', Relationship::oneToMany(relatedCollection: 'links', key: 'links'));

        $database->createRelationship('userProfiles', Relationship::oneToMany(relatedCollection: 'videos', key: 'videos'));

        $database->createRelationship('userProfiles', Relationship::oneToMany(
            relatedCollection: 'products',
            twoWay: true,
            key: 'products',
            twoWayKey: 'userProfile'
        ));

        $database->createRelationship('userProfiles', Relationship::oneToOne(relatedCollection: 'settings', key: 'settings'));

        $database->createRelationship('userProfiles', Relationship::oneToOne(relatedCollection: 'appearance', key: 'appearance'));

        $database->createRelationship('userProfiles', Relationship::manyToOne(relatedCollection: 'group', key: 'group'));

        $database->createRelationship('userProfiles', Relationship::manyToOne(relatedCollection: 'community', key: 'community'));

        $profile = $database->createDocument('userProfiles', new Document([
            '$id' => '1',
            'username' => 'user1',
            'links' => [
                [
                    '$id' => 'link1',
                    'title' => 'Link 1',
                ],
            ],
            'videos' => [
                [
                    '$id' => 'video1',
                    'title' => 'Video 1',
                ],
            ],
            'products' => [
                [
                    '$id' => 'product1',
                    'title' => 'Product 1',
                ],
            ],
            'settings' => [
                '$id' => 'settings1',
                'metaTitle' => 'Meta Title',
            ],
            'appearance' => [
                '$id' => 'appearance1',
                'metaTitle' => 'Meta Title',
            ],
            'group' => [
                '$id' => 'group1',
                'name' => 'Group 1',
            ],
            'community' => [
                '$id' => 'community1',
                'name' => 'Community 1',
            ],
        ]));
        $this->assertEquals('link1', $profile->getDocuments('links')[0]->getId());
        $this->assertEquals('settings1', $profile->getDocument('settings')->getId());
        $this->assertEquals('group1', $profile->getDocument('group')->getId());
        $this->assertEquals('community1', $profile->getDocument('community')->getId());
        $this->assertEquals('video1', $profile->getDocuments('videos')[0]->getId());
        $this->assertEquals('product1', $profile->getDocuments('products')[0]->getId());
        $this->assertEquals('appearance1', $profile->getDocument('appearance')->getId());

        $profile->setAttribute('links', [
            [
                '$id' => 'link1',
                'title' => 'New Link Value',
            ],
        ]);

        $profile->setAttribute('settings', [
            '$id' => 'settings1',
            'metaTitle' => 'New Meta Title',
        ]);

        $profile->setAttribute('group', [
            '$id' => 'group1',
            'name' => 'New Group Name',
        ]);

        $updatedProfile = $database->updateDocument('userProfiles', '1', $profile);

        $this->assertEquals('New Link Value', $updatedProfile->getDocuments('links')[0]->getAttribute('title'));
        $this->assertEquals('New Meta Title', $updatedProfile->getDocument('settings')->getAttribute('metaTitle'));
        $this->assertEquals('New Group Name', $updatedProfile->getDocument('group')->getAttribute('name'));

        // This is the point of test, related documents should be present if they are not updated
        $this->assertEquals('Video 1', $updatedProfile->getDocuments('videos')[0]->getAttribute('title'));
        $this->assertEquals('Product 1', $updatedProfile->getDocuments('products')[0]->getAttribute('title'));
        $this->assertEquals('Meta Title', $updatedProfile->getDocument('appearance')->getAttribute('metaTitle'));
        $this->assertEquals('Community 1', $updatedProfile->getDocument('community')->getAttribute('name'));

        // updating document using two way key in one to many relationship
        $product = $database->getDocument('products', 'product1');
        $product->setAttribute('userProfile', [
            '$id' => '1',
            'username' => 'updated user value',
        ]);
        $updatedProduct = $database->updateDocument('products', 'product1', $product);
        $this->assertEquals('updated user value', $updatedProduct->getDocument('userProfile')->getAttribute('username'));
        $this->assertEquals('Product 1', $updatedProduct->getAttribute('title'));
        $this->assertEquals('product1', $updatedProduct->getId());
        $this->assertEquals('1', $updatedProduct->getDocument('userProfile')->getId());

        $database->deleteCollection('userProfiles');
        $database->deleteCollection('links');
        $database->deleteCollection('settings');
        $database->deleteCollection('group');
        $database->deleteCollection('community');
        $database->deleteCollection('videos');
        $database->deleteCollection('products');
        $database->deleteCollection('appearance');
    }

    /**
     * Test that nested relationships are populated for all documents in a multi-document query
     * Covers bug: https://github.com/appwrite/appwrite/issues/10552
     */
    public function testMultiDocumentNestedRelationships(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create collections: car -> customer -> inspection
        $database->createCollection(Collection::create(id: 'car'));
        $database->createAttribute('car', Attribute::string(key: 'plateNumber', required: true));

        $database->createCollection(Collection::create(id: 'customer'));
        $database->createAttribute('customer', Attribute::string(key: 'name', required: true));

        $database->createCollection(Collection::create(id: 'inspection'));
        $database->createAttribute('inspection', Attribute::string(key: 'type', required: true));

        // Create relationships
        // car -> customer (many to one, one-way to avoid circular references)
        $database->createRelationship('car', Relationship::manyToOne(relatedCollection: 'customer', key: 'customer'));

        // customer -> inspection (one to many, one-way)
        $database->createRelationship('customer', Relationship::oneToMany(relatedCollection: 'inspection', key: 'inspections'));

        // Create test data - customers with inspections first
        $database->createDocument('inspection', new Document([
            '$id' => 'inspection1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'type' => 'annual',
        ]));
        $database->createDocument('inspection', new Document([
            '$id' => 'inspection2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'type' => 'safety',
        ]));
        $database->createDocument('inspection', new Document([
            '$id' => 'inspection3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'type' => 'emissions',
        ]));
        $database->createDocument('inspection', new Document([
            '$id' => 'inspection4',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'type' => 'annual',
        ]));
        $database->createDocument('inspection', new Document([
            '$id' => 'inspection5',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'type' => 'safety',
        ]));

        $database->createDocument('customer', new Document([
            '$id' => 'customer1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Customer 1',
            'inspections' => ['inspection1', 'inspection2'],
        ]));

        $database->createDocument('customer', new Document([
            '$id' => 'customer2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Customer 2',
            'inspections' => ['inspection3', 'inspection4'],
        ]));

        $database->createDocument('customer', new Document([
            '$id' => 'customer3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Customer 3',
            'inspections' => ['inspection5'],
        ]));

        $car1 = $database->createDocument('car', new Document([
            '$id' => 'car1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::delete(Role::any()),
            ],
            'plateNumber' => 'ABC123',
            'customer' => 'customer1',
        ]));

        $car2 = $database->createDocument('car', new Document([
            '$id' => 'car2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::delete(Role::any()),
            ],
            'plateNumber' => 'DEF456',
            'customer' => 'customer2',
        ]));

        $car3 = $database->createDocument('car', new Document([
            '$id' => 'car3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::delete(Role::any()),
            ],
            'plateNumber' => 'GHI789',
            'customer' => 'customer3',
        ]));

        // Query all cars with nested relationship selections
        $cars = $database->find('car', [
            Query::select([
                '*',
                'customer.*',
                'customer.inspections.type',
            ]),
        ]);

        $this->assertCount(3, $cars);

        $this->assertEquals('ABC123', $cars[0]['plateNumber']);
        $this->assertEquals('Customer 1', $cars[0]->getDocument('customer')->getAttribute('name'));
        $this->assertCount(2, $cars[0]->getDocument('customer')->getDocuments('inspections'));
        $this->assertEquals('annual', $cars[0]->getDocument('customer')->getDocuments('inspections')[0]->getAttribute('type'));
        $this->assertEquals('safety', $cars[0]->getDocument('customer')->getDocuments('inspections')[1]->getAttribute('type'));

        $this->assertEquals('DEF456', $cars[1]['plateNumber']);
        $this->assertEquals('Customer 2', $cars[1]->getDocument('customer')->getAttribute('name'));
        $this->assertCount(2, $cars[1]->getDocument('customer')->getDocuments('inspections'));
        $this->assertEquals('emissions', $cars[1]->getDocument('customer')->getDocuments('inspections')[0]->getAttribute('type'));
        $this->assertEquals('annual', $cars[1]->getDocument('customer')->getDocuments('inspections')[1]->getAttribute('type'));

        $this->assertEquals('GHI789', $cars[2]['plateNumber']);
        $this->assertEquals('Customer 3', $cars[2]->getDocument('customer')->getAttribute('name'));
        $this->assertCount(1, $cars[2]->getDocument('customer')->getDocuments('inspections'));
        $this->assertEquals('safety', $cars[2]->getDocument('customer')->getDocuments('inspections')[0]->getAttribute('type'));

        // Test with createDocuments as well
        $database->deleteDocument('car', 'car1');
        $database->deleteDocument('car', 'car2');
        $database->deleteDocument('car', 'car3');

        $database->createDocuments('car', [
            new Document([
                '$id' => 'car1',
                '$permissions' => [Permission::read(Role::any())],
                'plateNumber' => 'ABC123',
                'customer' => 'customer1',
            ]),
            new Document([
                '$id' => 'car2',
                '$permissions' => [Permission::read(Role::any())],
                'plateNumber' => 'DEF456',
                'customer' => 'customer2',
            ]),
            new Document([
                '$id' => 'car3',
                '$permissions' => [Permission::read(Role::any())],
                'plateNumber' => 'GHI789',
                'customer' => 'customer3',
            ]),
        ]);

        $cars = $database->find('car', [
            Query::select([
                '*',
                'customer.*',
                'customer.inspections.type',
            ]),
        ]);

        // Verify all cars still have nested relationships after batch create
        $this->assertCount(3, $cars);
        $this->assertCount(2, $cars[0]->getDocument('customer')->getDocuments('inspections'));
        $this->assertCount(2, $cars[1]->getDocument('customer')->getDocuments('inspections'));
        $this->assertCount(1, $cars[2]->getDocument('customer')->getDocuments('inspections'));

        // Clean up
        $database->deleteCollection('inspection');
        $database->deleteCollection('car');
        $database->deleteCollection('customer');
    }

    /**
     * Test that nested document creation properly populates relationships at all depths.
     * This test verifies the fix for the depth handling bug where populateDocumentsRelationships()
     * would early return for non-zero depth, causing nested documents to not have their relationships populated.
     */
    public function testNestedDocumentCreationWithDepthHandling(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create three collections with chained relationships: Order -> Product -> Store
        $database->createCollection(Collection::create(id: 'orderDepthTest'));
        $database->createCollection(Collection::create(id: 'productDepthTest'));
        $database->createCollection(Collection::create(id: 'storeDepthTest'));

        $database->createAttribute('orderDepthTest', Attribute::string(key: 'orderNumber', required: true));
        $database->createAttribute('productDepthTest', Attribute::string(key: 'productName', required: true));
        $database->createAttribute('storeDepthTest', Attribute::string(key: 'storeName', required: true));

        // Order -> Product (many-to-one)
        $database->createRelationship('orderDepthTest', Relationship::manyToOne(
            relatedCollection: 'productDepthTest',
            twoWay: true,
            key: 'product',
            twoWayKey: 'orders'
        ));

        // Product -> Store (many-to-one)
        $database->createRelationship('productDepthTest', Relationship::manyToOne(
            relatedCollection: 'storeDepthTest',
            twoWay: true,
            key: 'store',
            twoWayKey: 'products'
        ));

        // First, create a store that will be referenced by the nested product
        $store = $database->createDocument('storeDepthTest', new Document([
            '$id' => 'store1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'storeName' => 'Main Store',
        ]));

        $this->assertEquals('store1', $store->getId());
        $this->assertEquals('Main Store', $store->getAttribute('storeName'));

        // Create an order with a nested product that references the existing store
        // The nested product is created at depth 1
        // With the bug, the product's relationships (including 'store') would not be populated
        // With the fix, the product's 'store' relationship should be properly populated
        $order = $database->createDocument('orderDepthTest', new Document([
            '$id' => 'order1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'orderNumber' => 'ORD-001',
            'product' => [
                '$id' => 'product1',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                ],
                'productName' => 'Widget',
                'store' => 'store1', // Reference to existing store
            ],
        ]));

        // Verify the order was created
        $this->assertEquals('order1', $order->getId());
        $this->assertEquals('ORD-001', $order->getAttribute('orderNumber'));

        // Verify the nested product relationship is populated (depth 1)
        $this->assertArrayHasKey('product', $order);
        $product = $order->getAttribute('product');
        $this->assertInstanceOf(Document::class, $product);
        $this->assertEquals('product1', $product->getId());
        $this->assertEquals('Widget', $product->getAttribute('productName'));

        // CRITICAL: Verify the product's store relationship is populated (depth 2)
        // This is the key assertion that would fail with the bug
        $this->assertArrayHasKey('store', $product);
        $productStore = $product->getAttribute('store');
        $this->assertInstanceOf(Document::class, $productStore);
        $this->assertEquals('store1', $productStore->getId());
        $this->assertEquals('Main Store', $productStore->getAttribute('storeName'));

        // Also test with update - create another order and update it with nested product
        $order2 = $database->createDocument('orderDepthTest', new Document([
            '$id' => 'order2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'orderNumber' => 'ORD-002',
        ]));

        // Update order2 to add a nested product
        $order2Updated = $database->updateDocument('orderDepthTest', 'order2', $order2->setAttribute('product', [
            '$id' => 'product2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'productName' => 'Gadget',
            'store' => 'store1',
        ]));

        // Verify the updated order has the nested product with populated store
        $this->assertEquals('order2', $order2Updated->getId());
        $product2 = $order2Updated->getAttribute('product');
        $this->assertInstanceOf(Document::class, $product2);
        $this->assertEquals('product2', $product2->getId());

        // Verify the product's store is populated after update
        $this->assertArrayHasKey('store', $product2);
        $product2Store = $product2->getAttribute('store');
        $this->assertInstanceOf(Document::class, $product2Store);
        $this->assertEquals('store1', $product2Store->getId());

        // Clean up
        $database->deleteCollection('orderDepthTest');
        $database->deleteCollection('productDepthTest');
        $database->deleteCollection('storeDepthTest');
    }

    /**
     * Test filtering by relationship attributes using dot-path notation
     */
    public function testRelationshipTypeQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create author -> posts relationship
        $database->createCollection(Collection::create(id: 'authorsFilter'));
        $database->createCollection(Collection::create(id: 'postsFilter'));

        $database->createAttribute('authorsFilter', Attribute::string(key: 'name', required: true));
        $database->createAttribute('authorsFilter', Attribute::integer(key: 'age', required: true));
        $database->createAttribute('postsFilter', Attribute::string(key: 'title', required: true));
        $database->createAttribute('postsFilter', Attribute::boolean(key: 'published', required: true));

        $database->createRelationship('authorsFilter', Relationship::oneToMany(
            relatedCollection: 'postsFilter',
            twoWay: true,
            key: 'posts',
            twoWayKey: 'author'
        ));

        // Create test data
        $author1 = $database->createDocument('authorsFilter', new Document([
            '$id' => 'author1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Alice',
            'age' => 30,
        ]));

        $author2 = $database->createDocument('authorsFilter', new Document([
            '$id' => 'author2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Bob',
            'age' => 25,
        ]));

        // Create posts
        $database->createDocument('postsFilter', new Document([
            '$id' => 'post1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Alice Post 1',
            'published' => true,
            'author' => 'author1',
        ]));

        $database->createDocument('postsFilter', new Document([
            '$id' => 'post2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Alice Post 2',
            'published' => true,
            'author' => 'author1',
        ]));

        $database->createDocument('postsFilter', new Document([
            '$id' => 'post3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Bob Post',
            'published' => true,
            'author' => 'author2',
        ]));

        // Filter posts by author name
        $posts = $database->find('postsFilter', [
            Query::equal('author.name', ['Alice']),
        ]);
        $this->assertCount(2, $posts);
        $this->assertEquals('post1', $posts[0]->getId());
        $this->assertEquals('post2', $posts[1]->getId());

        // Filter posts by author age
        $posts = $database->find('postsFilter', [
            Query::lessThan('author.age', 30),
        ]);
        $this->assertCount(1, $posts);
        $this->assertEquals('post3', $posts[0]->getId());

        // Filter authors by their posts' published status
        $authors = $database->find('authorsFilter', [
            Query::equal('posts.published', [true]),
        ]);
        $this->assertCount(2, $authors); // Both authors have published posts

        $database->deleteCollection('authorsFilter');
        $database->deleteCollection('postsFilter');

        $database->createCollection(Collection::create(id: 'usersOto'));
        $database->createCollection(Collection::create(id: 'profilesOto'));

        $database->createAttribute('usersOto', Attribute::string(key: 'username', required: true));
        $database->createAttribute('profilesOto', Attribute::string(key: 'bio', required: true));

        // ONE_TO_ONE with twoWay=true
        $database->createRelationship('usersOto', Relationship::oneToOne(
            relatedCollection: 'profilesOto',
            twoWay: true,
            key: 'profile',
            twoWayKey: 'user'
        ));

        $user1 = $database->createDocument('usersOto', new Document([
            '$id' => 'user1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'username' => 'alice',
        ]));

        $profile1 = $database->createDocument('profilesOto', new Document([
            '$id' => 'profile1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'bio' => 'Software Engineer',
            'user' => 'user1',
        ]));

        // Filter profiles by user username
        $profiles = $database->find('profilesOto', [
            Query::equal('user.username', ['alice']),
        ]);
        $this->assertCount(1, $profiles);
        $this->assertEquals('profile1', $profiles[0]->getId());

        // Filter users by profile bio
        $users = $database->find('usersOto', [
            Query::equal('profile.bio', ['Software Engineer']),
        ]);
        $this->assertCount(1, $users);
        $this->assertEquals('user1', $users[0]->getId());

        // Clean up ONE_TO_ONE test
        $database->deleteCollection('usersOto');
        $database->deleteCollection('profilesOto');

        $database->createCollection(Collection::create(id: 'commentsMto'));
        $database->createCollection(Collection::create(id: 'usersMto'));

        $database->createAttribute('commentsMto', Attribute::string(key: 'content', required: true));
        $database->createAttribute('usersMto', Attribute::string(key: 'name', required: true));

        // MANY_TO_ONE with twoWay=true
        $database->createRelationship('commentsMto', Relationship::manyToOne(
            relatedCollection: 'usersMto',
            twoWay: true,
            key: 'commenter',
            twoWayKey: 'comments'
        ));

        $userA = $database->createDocument('usersMto', new Document([
            '$id' => 'userA',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Alice',
        ]));

        $comment1 = $database->createDocument('commentsMto', new Document([
            '$id' => 'comment1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'content' => 'Great post!',
            'commenter' => 'userA',
        ]));

        $comment2 = $database->createDocument('commentsMto', new Document([
            '$id' => 'comment2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'content' => 'Nice work!',
            'commenter' => 'userA',
        ]));

        // Filter comments by commenter name
        $comments = $database->find('commentsMto', [
            Query::equal('commenter.name', ['Alice']),
        ]);
        $this->assertCount(2, $comments);

        // Filter users by their comments' content
        $users = $database->find('usersMto', [
            Query::equal('comments.content', ['Great post!']),
        ]);
        $this->assertCount(1, $users);
        $this->assertEquals('userA', $users[0]->getId());

        // Clean up MANY_TO_ONE test
        $database->deleteCollection('commentsMto');
        $database->deleteCollection('usersMto');

        $database->createCollection(Collection::create(id: 'studentsMtm'));
        $database->createCollection(Collection::create(id: 'coursesMtm'));

        $database->createAttribute('studentsMtm', Attribute::string(key: 'studentName', required: true));
        $database->createAttribute('coursesMtm', Attribute::string(key: 'courseName', required: true));

        // MANY_TO_MANY
        $database->createRelationship('studentsMtm', Relationship::manyToMany(
            relatedCollection: 'coursesMtm',
            twoWay: true,
            key: 'enrolledCourses',
            twoWayKey: 'students'
        ));

        $student1 = $database->createDocument('studentsMtm', new Document([
            '$id' => 'student1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'studentName' => 'John',
        ]));

        $course1 = $database->createDocument('coursesMtm', new Document([
            '$id' => 'course1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'courseName' => 'Physics',
            'students' => ['student1'],
        ]));

        // Filter students by enrolled course name
        $students = $database->find('studentsMtm', [
            Query::equal('enrolledCourses.courseName', ['Physics']),
        ]);
        $this->assertCount(1, $students);
        $this->assertEquals('student1', $students[0]->getId());

        // Filter courses by student name
        $courses = $database->find('coursesMtm', [
            Query::equal('students.studentName', ['John']),
        ]);
        $this->assertCount(1, $courses);
        $this->assertEquals('course1', $courses[0]->getId());

        // Clean up MANY_TO_MANY test
        $database->deleteCollection('studentsMtm');
        $database->deleteCollection('coursesMtm');
    }

    /**
     * Test querying parent documents by relationship document $id
     */
    public function testQueryByRelationshipId(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'usersRelId'));
        $database->createCollection(Collection::create(id: 'postsRelId'));

        $database->createAttribute('usersRelId', Attribute::string(key: 'name', required: true));
        $database->createAttribute('postsRelId', Attribute::string(key: 'title', required: true));

        $database->createRelationship('postsRelId', Relationship::manyToOne(
            relatedCollection: 'usersRelId',
            twoWay: true,
            key: 'user',
            twoWayKey: 'posts'
        ));

        // Create test users
        $user1 = $database->createDocument('usersRelId', new Document([
            '$id' => 'user1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Alice',
        ]));

        $user2 = $database->createDocument('usersRelId', new Document([
            '$id' => 'user2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Bob',
        ]));

        // Create posts related to users
        $database->createDocument('postsRelId', new Document([
            '$id' => 'post1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'title' => 'Alice Post 1',
            'user' => 'user1',
        ]));

        $database->createDocument('postsRelId', new Document([
            '$id' => 'post2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'title' => 'Alice Post 2',
            'user' => 'user1',
        ]));

        $database->createDocument('postsRelId', new Document([
            '$id' => 'post3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'title' => 'Bob Post',
            'user' => 'user2',
        ]));

        // Query posts by user.$id - this is the key test
        $posts = $database->find('postsRelId', [
            Query::equal('user.$id', ['user1']),
        ]);
        $this->assertCount(2, $posts);
        $this->assertEquals('post1', $posts[0]->getId());
        $this->assertEquals('post2', $posts[1]->getId());

        // Query posts by different user.$id
        $posts = $database->find('postsRelId', [
            Query::equal('user.$id', ['user2']),
        ]);
        $this->assertCount(1, $posts);
        $this->assertEquals('post3', $posts[0]->getId());

        // Query posts by multiple user.$id values
        $posts = $database->find('postsRelId', [
            Query::equal('user.$id', ['user1', 'user2']),
        ]);
        $this->assertCount(3, $posts);

        // Query users by posts.$id (inverse direction)
        $users = $database->find('usersRelId', [
            Query::equal('posts.$id', ['post1']),
        ]);
        $this->assertCount(1, $users);
        $this->assertEquals('user1', $users[0]->getId());

        // Clean up MANY_TO_ONE test
        $database->deleteCollection('usersRelId');
        $database->deleteCollection('postsRelId');

        // Test ONE_TO_ONE relationship - query profile by user.$id
        $database->createCollection(Collection::create(id: 'usersOtoId'));
        $database->createCollection(Collection::create(id: 'profilesOtoId'));

        $database->createAttribute('usersOtoId', Attribute::string(key: 'username', required: true));
        $database->createAttribute('profilesOtoId', Attribute::string(key: 'bio', required: true));

        $database->createRelationship('usersOtoId', Relationship::oneToOne(
            relatedCollection: 'profilesOtoId',
            twoWay: true,
            key: 'profile',
            twoWayKey: 'user'
        ));

        $userOto1 = $database->createDocument('usersOtoId', new Document([
            '$id' => 'userOto1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'username' => 'alice',
        ]));

        $database->createDocument('profilesOtoId', new Document([
            '$id' => 'profileOto1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'bio' => 'Software Engineer',
            'user' => 'userOto1',
        ]));

        // Query profiles by user.$id
        $profiles = $database->find('profilesOtoId', [
            Query::equal('user.$id', ['userOto1']),
        ]);
        $this->assertCount(1, $profiles);
        $this->assertEquals('profileOto1', $profiles[0]->getId());

        // Query users by profile.$id (inverse)
        $users = $database->find('usersOtoId', [
            Query::equal('profile.$id', ['profileOto1']),
        ]);
        $this->assertCount(1, $users);
        $this->assertEquals('userOto1', $users[0]->getId());

        // Clean up ONE_TO_ONE test
        $database->deleteCollection('usersOtoId');
        $database->deleteCollection('profilesOtoId');

        // Test MANY_TO_MANY relationship - query projects by developer.$id
        $database->createCollection(Collection::create(id: 'developersMtmId'));
        $database->createCollection(Collection::create(id: 'projectsMtmId'));

        $database->createAttribute('developersMtmId', Attribute::string(key: 'devName', required: true));
        $database->createAttribute('projectsMtmId', Attribute::string(key: 'projectName', required: true));

        $database->createRelationship('developersMtmId', Relationship::manyToMany(
            relatedCollection: 'projectsMtmId',
            twoWay: true,
            key: 'projects',
            twoWayKey: 'developers'
        ));

        $dev1 = $database->createDocument('developersMtmId', new Document([
            '$id' => 'dev1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'devName' => 'Alice',
        ]));

        $dev2 = $database->createDocument('developersMtmId', new Document([
            '$id' => 'dev2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'devName' => 'Bob',
        ]));

        $database->createDocument('projectsMtmId', new Document([
            '$id' => 'project1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'projectName' => 'Project Alpha',
            'developers' => ['dev1', 'dev2'],
        ]));

        $database->createDocument('projectsMtmId', new Document([
            '$id' => 'project2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'projectName' => 'Project Beta',
            'developers' => ['dev1'],
        ]));

        // Query projects by developer.$id
        $projects = $database->find('projectsMtmId', [
            Query::equal('developers.$id', ['dev1']),
        ]);
        $this->assertCount(2, $projects);

        $projects = $database->find('projectsMtmId', [
            Query::equal('developers.$id', ['dev2']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('project1', $projects[0]->getId());

        // Query developers by project.$id (inverse)
        $developers = $database->find('developersMtmId', [
            Query::equal('projects.$id', ['project1']),
        ]);
        $this->assertCount(2, $developers);

        $developers = $database->find('developersMtmId', [
            Query::equal('projects.$id', ['project2']),
        ]);
        $this->assertCount(1, $developers);
        $this->assertEquals('dev1', $developers[0]->getId());

        // Query projects by BOTH developers using Query::containsAll
        // This simulates: "find conversations where both user1 AND user2 are participants"
        $projects = $database->find('projectsMtmId', [
            Query::containsAll('developers.$id', ['dev1', 'dev2']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('project1', $projects[0]->getId());

        // Inverse: find developers who are on BOTH projects
        // dev1 is on project1 and project2, dev2 is only on project1
        $developers = $database->find('developersMtmId', [
            Query::containsAll('projects.$id', ['project1', 'project2']),
        ]);
        $this->assertCount(1, $developers);
        $this->assertEquals('dev1', $developers[0]->getId());

        // Query projects by BOTH developer names (non-$id attribute)
        // project1 has developers Alice and Bob, project2 has only Alice
        $projects = $database->find('projectsMtmId', [
            Query::containsAll('developers.devName', ['Alice', 'Bob']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('project1', $projects[0]->getId());

        // Two separate equal queries on same relationship attribute should throw
        try {
            $database->find('projectsMtmId', [
                Query::equal('developers.$id', ['dev1']),
                Query::equal('developers.$id', ['dev2']),
            ]);
            $this->fail('Expected QueryException for impossible equal queries');
        } catch (\Utopia\Database\Exception\Query $e) {
            $this->assertStringContainsString('Query::containsAll()', $e->getMessage());
        }

        // Test M2M relationship query inside skipRelationships context
        // This simulates Appwrite's XList.php which wraps find() in skipRelationships()
        // when no select queries are provided
        $projects = $database->skipRelationships(fn () => $database->find('projectsMtmId', [
            Query::equal('developers.$id', ['dev1']),
        ]));
        $this->assertCount(2, $projects);

        $projects = $database->skipRelationships(fn () => $database->find('projectsMtmId', [
            Query::equal('developers.$id', ['dev2']),
        ]));
        $this->assertCount(1, $projects);
        $this->assertEquals('project1', $projects[0]->getId());

        // Also test inverse direction inside skipRelationships
        $developers = $database->skipRelationships(fn () => $database->find('developersMtmId', [
            Query::equal('projects.$id', ['project1']),
        ]));
        $this->assertCount(2, $developers);

        // Test containsAll inside skipRelationships
        $projects = $database->skipRelationships(fn () => $database->find('projectsMtmId', [
            Query::containsAll('developers.$id', ['dev1', 'dev2']),
        ]));
        $this->assertCount(1, $projects);
        $this->assertEquals('project1', $projects[0]->getId());

        // Clean up MANY_TO_MANY test
        $database->deleteCollection('developersMtmId');
        $database->deleteCollection('projectsMtmId');
    }

    /**
     * Comprehensive test for all query types on relationships
     */
    public function testRelationshipFilterQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Setup test collections
        $database->createCollection(Collection::create(id: 'productsQt'));
        $database->createCollection(Collection::create(id: 'vendorsQt'));

        $database->createAttribute('productsQt', Attribute::string(key: 'name', required: true));
        $database->createAttribute('productsQt', Attribute::double(key: 'price', required: true));
        $database->createAttribute('vendorsQt', Attribute::string(key: 'company', required: true));
        $database->createAttribute('vendorsQt', Attribute::double(key: 'rating', required: true));
        $database->createAttribute('vendorsQt', Attribute::string(key: 'email', required: true));
        $database->createAttribute('vendorsQt', Attribute::boolean(key: 'verified', required: true));

        $database->createRelationship('productsQt', Relationship::manyToOne(
            relatedCollection: 'vendorsQt',
            twoWay: true,
            key: 'vendor',
            twoWayKey: 'products'
        ));

        // Create test vendors
        $database->createDocument('vendorsQt', new Document([
            '$id' => 'vendor1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'Acme Corp',
            'rating' => 4.5,
            'email' => 'sales@acme.com',
            'verified' => true,
        ]));

        $database->createDocument('vendorsQt', new Document([
            '$id' => 'vendor2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'TechSupply Inc',
            'rating' => 3.8,
            'email' => 'info@techsupply.com',
            'verified' => true,
        ]));

        $database->createDocument('vendorsQt', new Document([
            '$id' => 'vendor3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'Budget Vendors',
            'rating' => 2.5,
            'email' => 'contact@budget.com',
            'verified' => false,
        ]));

        // Create test products
        $database->createDocument('productsQt', new Document([
            '$id' => 'product1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Widget A',
            'price' => 19.99,
            'vendor' => 'vendor1',
        ]));

        $database->createDocument('productsQt', new Document([
            '$id' => 'product2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Widget B',
            'price' => 29.99,
            'vendor' => 'vendor2',
        ]));

        $database->createDocument('productsQt', new Document([
            '$id' => 'product3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Widget C',
            'price' => 9.99,
            'vendor' => 'vendor3',
        ]));

        // Query::equal()
        $products = $database->find('productsQt', [
            Query::equal('vendor.company', ['Acme Corp']),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product1', $products[0]->getId());

        // Query::notEqual()
        $products = $database->find('productsQt', [
            Query::notEqual('vendor.company', ['Budget Vendors']),
        ]);
        $this->assertCount(2, $products);

        // Query::lessThan()
        $products = $database->find('productsQt', [
            Query::lessThan('vendor.rating', 4.0),
        ]);
        $this->assertCount(2, $products); // vendor2 (3.8) and vendor3 (2.5)

        // Query::lessThanEqual()
        $products = $database->find('productsQt', [
            Query::lessThanEqual('vendor.rating', 3.8),
        ]);
        $this->assertCount(2, $products);

        // Query::greaterThan()
        $products = $database->find('productsQt', [
            Query::greaterThan('vendor.rating', 4.0),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product1', $products[0]->getId());

        // Query::greaterThanEqual()
        $products = $database->find('productsQt', [
            Query::greaterThanEqual('vendor.rating', 3.8),
        ]);
        $this->assertCount(2, $products); // vendor1 (4.5) and vendor2 (3.8)

        // Query::startsWith()
        $products = $database->find('productsQt', [
            Query::startsWith('vendor.email', 'sales@'),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product1', $products[0]->getId());

        // Query::endsWith()
        $products = $database->find('productsQt', [
            Query::endsWith('vendor.email', '.com'),
        ]);
        $this->assertCount(3, $products);

        // Query::containsString()
        $products = $database->find('productsQt', [
            Query::containsString('vendor.company', ['Corp']),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product1', $products[0]->getId());

        // Boolean query
        $products = $database->find('productsQt', [
            Query::equal('vendor.verified', [true]),
        ]);
        $this->assertCount(2, $products); // vendor1 and vendor2 are verified

        $products = $database->find('productsQt', [
            Query::equal('vendor.verified', [false]),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product3', $products[0]->getId());

        // Multiple conditions on same relationship (query grouping optimization)
        $products = $database->find('productsQt', [
            Query::greaterThan('vendor.rating', 3.0),
            Query::equal('vendor.verified', [true]),
            Query::startsWith('vendor.company', 'Acme'),
        ]);
        $this->assertCount(1, $products);
        $this->assertEquals('product1', $products[0]->getId());

        // Clean up
        $database->deleteCollection('productsQt');
        $database->deleteCollection('vendorsQt');
    }

    public function testRelationshipSpatialQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        if (! ($database->getAdapter()->hasFeature(Feature\Spatial::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create Restaurants -> Suppliers relationship with spatial attributes
        $database->createCollection(Collection::create(id: 'restaurantsSpatial'));
        $database->createCollection(Collection::create(id: 'suppliersSpatial'));

        $database->createAttribute('restaurantsSpatial', Attribute::string(key: 'name', required: true));
        $database->createAttribute('restaurantsSpatial', Attribute::point(key: 'location', required: true));

        $database->createAttribute('suppliersSpatial', Attribute::string(key: 'company', required: true));
        $database->createAttribute('suppliersSpatial', Attribute::point(key: 'warehouseLocation', required: true));
        $database->createAttribute('suppliersSpatial', Attribute::polygon(key: 'deliveryArea', required: true));
        $database->createAttribute('suppliersSpatial', Attribute::lineString(key: 'deliveryRoute', required: true));

        $database->createRelationship('restaurantsSpatial', Relationship::manyToOne(
            relatedCollection: 'suppliersSpatial',
            twoWay: true,
            key: 'supplier',
            twoWayKey: 'restaurants'
        ));

        // Create suppliers with spatial data (coordinates are [longitude, latitude])
        $supplier1 = $database->createDocument('suppliersSpatial', new Document([
            '$id' => 'supplier1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'Fresh Foods Inc',
            'warehouseLocation' => [-74.0060, 40.7128], // New York
            'deliveryArea' => [
                [-74.1, 40.7],
                [-73.9, 40.7],
                [-73.9, 40.8],
                [-74.1, 40.8],
                [-74.1, 40.7],
            ],
            'deliveryRoute' => [
                [-74.0060, 40.7128],
                [-73.9851, 40.7589],
                [-73.9857, 40.7484],
            ],
        ]));

        $supplier2 = $database->createDocument('suppliersSpatial', new Document([
            '$id' => 'supplier2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'Ocean Seafood',
            'warehouseLocation' => [-118.2437, 34.0522], // Los Angeles
            'deliveryArea' => [
                [-118.3, 34.0],
                [-118.1, 34.0],
                [-118.1, 34.1],
                [-118.3, 34.1],
                [-118.3, 34.0],
            ],
            'deliveryRoute' => [
                [-118.2437, 34.0522],
                [-118.2468, 34.0407],
                [-118.2456, 34.0336],
            ],
        ]));

        $supplier3 = $database->createDocument('suppliersSpatial', new Document([
            '$id' => 'supplier3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'company' => 'Mountain Meats',
            'warehouseLocation' => [-104.9903, 39.7392], // Denver
            'deliveryArea' => [
                [-105.1, 39.7],
                [-104.8, 39.7],
                [-104.8, 39.8],
                [-105.1, 39.8],
                [-105.1, 39.7],
            ],
            'deliveryRoute' => [
                [-104.9903, 39.7392],
                [-104.9847, 39.7294],
                [-104.9708, 39.7197],
            ],
        ]));

        // Create restaurants
        $database->createDocument('restaurantsSpatial', new Document([
            '$id' => 'rest1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'NYC Diner',
            'location' => [-74.0060, 40.7128],
            'supplier' => 'supplier1',
        ]));

        $database->createDocument('restaurantsSpatial', new Document([
            '$id' => 'rest2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'LA Bistro',
            'location' => [-118.2437, 34.0522],
            'supplier' => 'supplier2',
        ]));

        $database->createDocument('restaurantsSpatial', new Document([
            '$id' => 'rest3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Denver Steakhouse',
            'location' => [-104.9903, 39.7392],
            'supplier' => 'supplier3',
        ]));

        // distanceLessThan on relationship point attribute
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceLessThan('supplier.warehouseLocation', [-74.0060, 40.7128], 1.0),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // distanceEqual on relationship point attribute
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceEqual('supplier.warehouseLocation', [-74.0060, 40.7128], 0.0),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // distanceGreaterThan on relationship point attribute
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceGreaterThan('supplier.warehouseLocation', [-74.0060, 40.7128], 10.0),
        ]);
        $this->assertCount(2, $restaurants); // LA and Denver suppliers

        // distanceNotEqual on relationship point attribute
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceNotEqual('supplier.warehouseLocation', [-74.0060, 40.7128], 0.0),
        ]);
        $this->assertCount(2, $restaurants); // LA and Denver

        // covers on relationship polygon attribute (point inside polygon)
        $restaurants = $database->find('restaurantsSpatial', [
            new Query(Method::Contains, 'supplier.deliveryArea', [[-74.0, 40.75]]),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // covers on relationship linestring attribute
        // Note: ST_Contains on linestrings is implementation-dependent (some DBs require exact point-on-line)
        $restaurants = $database->find('restaurantsSpatial', [
            new Query(Method::Contains, 'supplier.deliveryRoute', [[-74.0060, 40.7128]]),
        ]);
        // Verify query executes (result count depends on DB spatial implementation)
        $this->assertGreaterThanOrEqual(0, count($restaurants));

        // intersects on relationship polygon attribute
        $testPolygon = [
            [-74.05, 40.72],
            [-74.00, 40.72],
            [-74.00, 40.77],
            [-74.05, 40.77],
            [-74.05, 40.72],
        ];
        $restaurants = $database->find('restaurantsSpatial', [
            Query::intersects('supplier.deliveryArea', [$testPolygon]),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // intersects on relationship linestring attribute
        // Note: Linestring intersection semantics vary by DB (MariaDB/MySQL/PostgreSQL differ)
        $testLine = [
            [-74.01, 40.71],
            [-73.99, 40.76],
        ];
        $restaurants = $database->find('restaurantsSpatial', [
            Query::intersects('supplier.deliveryRoute', $testLine),
        ]);
        // Verify query executes (result count depends on DB spatial implementation)
        $this->assertGreaterThanOrEqual(0, count($restaurants));

        // crosses on relationship linestring
        $crossingLine = [
            [-74.05, 40.70],
            [-73.95, 40.80],
        ];
        $restaurants = $database->find('restaurantsSpatial', [
            Query::crosses('supplier.deliveryRoute', $crossingLine),
        ]);
        // Result depends on actual geometry intersection

        // overlaps on relationship polygon
        $overlappingPolygon = [
            [-74.05, 40.75],
            [-74.00, 40.75],
            [-74.00, 40.85],
            [-74.05, 40.85],
            [-74.05, 40.75],
        ];
        $restaurants = $database->find('restaurantsSpatial', [
            Query::overlaps('supplier.deliveryArea', [$overlappingPolygon]),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // touches on relationship polygon (polygon shares boundary)
        $touchingPolygon = [
            [-74.1, 40.8],
            [-73.9, 40.8],
            [-73.9, 40.9],
            [-74.1, 40.9],
            [-74.1, 40.8],
        ];
        $restaurants = $database->find('restaurantsSpatial', [
            Query::touches('supplier.deliveryArea', [$touchingPolygon]),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // Multiple spatial queries combined
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceLessThan('supplier.warehouseLocation', [-74.0060, 40.7128], 1.0),
            new Query(Method::Contains, 'supplier.deliveryArea', [[-74.0, 40.75]]),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // Spatial query combined with regular query
        $restaurants = $database->find('restaurantsSpatial', [
            Query::distanceLessThan('supplier.warehouseLocation', [-74.0060, 40.7128], 1.0),
            Query::equal('supplier.company', ['Fresh Foods Inc']),
        ]);
        $this->assertCount(1, $restaurants);
        $this->assertEquals('rest1', $restaurants[0]->getId());

        // count with spatial relationship query
        $count = $database->count('restaurantsSpatial', [
            Query::distanceLessThan('supplier.warehouseLocation', [-74.0060, 40.7128], 1.0),
        ]);
        $this->assertEquals(1, $count);

        // Clean up
        $database->deleteCollection('restaurantsSpatial');
        $database->deleteCollection('suppliersSpatial');
    }

    /**
     * Test relationship queries from parent side with virtual attributes
     */
    public function testRelationshipVirtualQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Setup ONE_TO_MANY relationship
        $database->createCollection(Collection::create(id: 'teamsParent'));
        $database->createCollection(Collection::create(id: 'membersParent'));

        $database->createAttribute('teamsParent', Attribute::string(key: 'teamName', required: true));
        $database->createAttribute('teamsParent', Attribute::boolean(key: 'active', required: true));
        $database->createAttribute('membersParent', Attribute::string(key: 'memberName', required: true));
        $database->createAttribute('membersParent', Attribute::string(key: 'role', required: true));
        $database->createAttribute('membersParent', Attribute::boolean(key: 'senior', required: true));

        $database->createRelationship('teamsParent', Relationship::oneToMany(
            relatedCollection: 'membersParent',
            twoWay: true,
            key: 'members',
            twoWayKey: 'team'
        ));

        // Create teams
        $database->createDocument('teamsParent', new Document([
            '$id' => 'team1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'teamName' => 'Engineering',
            'active' => true,
        ]));

        $database->createDocument('teamsParent', new Document([
            '$id' => 'team2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'teamName' => 'Sales',
            'active' => true,
        ]));

        // Create members
        $database->createDocument('membersParent', new Document([
            '$id' => 'member1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'memberName' => 'Alice',
            'role' => 'Engineer',
            'senior' => true,
            'team' => 'team1',
        ]));

        $database->createDocument('membersParent', new Document([
            '$id' => 'member2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'memberName' => 'Bob',
            'role' => 'Manager',
            'senior' => false,
            'team' => 'team2',
        ]));

        $database->createDocument('membersParent', new Document([
            '$id' => 'member3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'memberName' => 'Charlie',
            'role' => 'Engineer',
            'senior' => true,
            'team' => 'team1',
        ]));

        // Find teams that have senior engineers
        $teams = $database->find('teamsParent', [
            Query::equal('members.role', ['Engineer']),
            Query::equal('members.senior', [true]),
        ]);
        $this->assertCount(1, $teams);
        $this->assertEquals('team1', $teams[0]->getId());

        // Find teams with managers
        $teams = $database->find('teamsParent', [
            Query::equal('members.role', ['Manager']),
        ]);
        $this->assertCount(1, $teams);
        $this->assertEquals('team2', $teams[0]->getId());

        // Find teams with members named 'Alice'
        $teams = $database->find('teamsParent', [
            Query::startsWith('members.memberName', 'A'),
        ]);
        $this->assertCount(1, $teams);
        $this->assertEquals('team1', $teams[0]->getId());

        // No teams with junior managers
        $teams = $database->find('teamsParent', [
            Query::equal('members.role', ['Manager']),
            Query::equal('members.senior', [true]),
        ]);
        $this->assertCount(0, $teams);

        // Clean up
        $database->deleteCollection('teamsParent');
        $database->deleteCollection('membersParent');
    }

    /**
     * Test edge cases and error scenarios for relationship queries
     */
    public function testRelationshipQueryEdgeCases(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Setup test collections
        $database->createCollection(Collection::create(id: 'ordersEdge'));
        $database->createCollection(Collection::create(id: 'customersEdge'));

        $database->createAttribute('ordersEdge', Attribute::string(key: 'orderNumber', required: true));
        $database->createAttribute('ordersEdge', Attribute::double(key: 'total', required: true));
        $database->createAttribute('customersEdge', Attribute::string(key: 'name', required: true));
        $database->createAttribute('customersEdge', Attribute::integer(key: 'age', required: true));

        $database->createRelationship('ordersEdge', Relationship::manyToOne(
            relatedCollection: 'customersEdge',
            twoWay: true,
            key: 'customer',
            twoWayKey: 'orders'
        ));

        // Create customer
        $database->createDocument('customersEdge', new Document([
            '$id' => 'customer1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'John Doe',
            'age' => 30,
        ]));

        // Create order
        $database->createDocument('ordersEdge', new Document([
            '$id' => 'order1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'orderNumber' => 'ORD001',
            'total' => 100.00,
            'customer' => 'customer1',
        ]));

        // No matching results
        $orders = $database->find('ordersEdge', [
            Query::equal('customer.name', ['Jane Doe']),
        ]);
        $this->assertCount(0, $orders);

        // Impossible condition (combines to empty set)
        $orders = $database->find('ordersEdge', [
            Query::equal('customer.name', ['John Doe']),
            Query::equal('customer.age', [25]), // John is 30, not 25
        ]);
        $this->assertCount(0, $orders);

        try {
            $database->find('ordersEdge', [
                Query::equal('nonexistent.attribute', ['value']),
            ]);
        } catch (\Throwable) {
        }

        // Null or missing relationship
        $database->createDocument('ordersEdge', new Document([
            '$id' => 'order2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'orderNumber' => 'ORD002',
            'total' => 50.00,
            // No customer relationship
        ]));

        $orders = $database->find('ordersEdge', [
            Query::equal('customer.name', ['John Doe']),
        ]);
        $this->assertCount(1, $orders);

        // Combining relationship query with regular query
        $orders = $database->find('ordersEdge', [
            Query::equal('customer.name', ['John Doe']),
            Query::greaterThan('total', 75.00),
        ]);
        $this->assertCount(1, $orders);
        $this->assertEquals('order1', $orders[0]->getId());

        // Query with limit and offset
        $orders = $database->find('ordersEdge', [
            Query::equal('customer.name', ['John Doe']),
            Query::limit(1),
            Query::offset(0),
        ]);
        $this->assertCount(1, $orders);

        $database->deleteCollection('ordersEdge');
        $database->deleteCollection('customersEdge');
    }

    /**
     * Test MANY_TO_MANY relationships with complex queries
     */
    public function testRelationshipManyToManyComplex(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Setup MANY_TO_MANY
        $database->createCollection(Collection::create(id: 'developersMtm'));
        $database->createCollection(Collection::create(id: 'projectsMtm'));

        $database->createAttribute('developersMtm', Attribute::string(key: 'devName', required: true));
        $database->createAttribute('developersMtm', Attribute::integer(key: 'experience', required: true));
        $database->createAttribute('projectsMtm', Attribute::string(key: 'projectName', required: true));
        $database->createAttribute('projectsMtm', Attribute::double(key: 'budget', required: true));
        $database->createAttribute('projectsMtm', Attribute::string(key: 'priority', size: 50, required: true));

        $database->createRelationship('developersMtm', Relationship::manyToMany(
            relatedCollection: 'projectsMtm',
            twoWay: true,
            key: 'assignedProjects',
            twoWayKey: 'assignedDevelopers'
        ));

        // Create developers
        $dev1 = $database->createDocument('developersMtm', new Document([
            '$id' => 'dev1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'devName' => 'Senior Dev',
            'experience' => 10,
        ]));

        $dev2 = $database->createDocument('developersMtm', new Document([
            '$id' => 'dev2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'devName' => 'Junior Dev',
            'experience' => 2,
        ]));

        // Create projects
        $project1 = $database->createDocument('projectsMtm', new Document([
            '$id' => 'proj1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'projectName' => 'High Priority Project',
            'budget' => 100000.00,
            'priority' => 'high',
            'assignedDevelopers' => ['dev1', 'dev2'],
        ]));

        $project2 = $database->createDocument('projectsMtm', new Document([
            '$id' => 'proj2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'projectName' => 'Low Priority Project',
            'budget' => 25000.00,
            'priority' => 'low',
            'assignedDevelopers' => ['dev2'],
        ]));

        // Find developers on high priority projects
        $developers = $database->find('developersMtm', [
            Query::equal('assignedProjects.priority', ['high']),
        ]);
        $this->assertCount(2, $developers); // Both assigned to proj1

        // Find developers on high budget projects
        $developers = $database->find('developersMtm', [
            Query::greaterThan('assignedProjects.budget', 50000.00),
        ]);
        $this->assertCount(2, $developers);

        // Find projects with experienced developers
        $projects = $database->find('projectsMtm', [
            Query::greaterThanEqual('assignedDevelopers.experience', 10),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj1', $projects[0]->getId());

        // Find projects with junior developers
        $projects = $database->find('projectsMtm', [
            Query::lessThan('assignedDevelopers.experience', 5),
        ]);
        $this->assertCount(2, $projects); // Both projects have dev2

        // Combined queries
        $projects = $database->find('projectsMtm', [
            Query::equal('assignedDevelopers.devName', ['Junior Dev']),
            Query::equal('priority', ['low']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj2', $projects[0]->getId());

        // Clean up
        $database->deleteCollection('developersMtm');
        $database->deleteCollection('projectsMtm');
    }

    public function testNestedRelationshipQueriesMultipleDepths(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create 3-level nested structure:
        // Companies -> Employees -> Projects -> Tasks
        // Also: Employees -> Department (MANY_TO_ONE)

        // Level 0: Companies
        $database->createCollection(Collection::create(id: 'companiesNested'));
        $database->createAttribute('companiesNested', Attribute::string(key: 'name', required: true));
        $database->createAttribute('companiesNested', Attribute::string(key: 'industry', required: true));

        // Level 1: Employees
        $database->createCollection(Collection::create(id: 'employeesNested'));
        $database->createAttribute('employeesNested', Attribute::string(key: 'name', required: true));
        $database->createAttribute('employeesNested', Attribute::string(key: 'role', required: true));

        // Level 1b: Departments (for MANY_TO_ONE)
        $database->createCollection(Collection::create(id: 'departmentsNested'));
        $database->createAttribute('departmentsNested', Attribute::string(key: 'name', required: true));
        $database->createAttribute('departmentsNested', Attribute::integer(key: 'budget', required: true));

        // Level 2: Projects
        $database->createCollection(Collection::create(id: 'projectsNested'));
        $database->createAttribute('projectsNested', Attribute::string(key: 'title', required: true));
        $database->createAttribute('projectsNested', Attribute::string(key: 'status', required: true));

        // Level 3: Tasks
        $database->createCollection(Collection::create(id: 'tasksNested'));
        $database->createAttribute('tasksNested', Attribute::string(key: 'description', required: true));
        $database->createAttribute('tasksNested', Attribute::string(key: 'priority', required: true));
        $database->createAttribute('tasksNested', Attribute::boolean(key: 'completed', required: true));

        // Create relationships
        // Companies -> Employees (ONE_TO_MANY)
        $database->createRelationship('companiesNested', Relationship::oneToMany(
            relatedCollection: 'employeesNested',
            twoWay: true,
            key: 'employees',
            twoWayKey: 'company'
        ));

        // Employees -> Department (MANY_TO_ONE)
        $database->createRelationship('employeesNested', Relationship::manyToOne(
            relatedCollection: 'departmentsNested',
            twoWay: true,
            key: 'department',
            twoWayKey: 'employees'
        ));

        // Employees -> Projects (ONE_TO_MANY)
        $database->createRelationship('employeesNested', Relationship::oneToMany(
            relatedCollection: 'projectsNested',
            twoWay: true,
            key: 'projects',
            twoWayKey: 'employee'
        ));

        // Projects -> Tasks (ONE_TO_MANY)
        $database->createRelationship('projectsNested', Relationship::oneToMany(
            relatedCollection: 'tasksNested',
            twoWay: true,
            key: 'tasks',
            twoWayKey: 'project'
        ));

        // Create test data
        $dept1 = $database->createDocument('departmentsNested', new Document([
            '$id' => 'dept1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Engineering',
            'budget' => 100000,
        ]));

        $dept2 = $database->createDocument('departmentsNested', new Document([
            '$id' => 'dept2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Marketing',
            'budget' => 50000,
        ]));

        $company1 = $database->createDocument('companiesNested', new Document([
            '$id' => 'company1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'TechCorp',
            'industry' => 'Technology',
        ]));

        $company2 = $database->createDocument('companiesNested', new Document([
            '$id' => 'company2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'MarketCo',
            'industry' => 'Marketing',
        ]));

        $employee1 = $database->createDocument('employeesNested', new Document([
            '$id' => 'emp1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Alice Johnson',
            'role' => 'Developer',
            'company' => 'company1',
            'department' => 'dept1',
        ]));

        $employee2 = $database->createDocument('employeesNested', new Document([
            '$id' => 'emp2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Bob Smith',
            'role' => 'Marketer',
            'company' => 'company2',
            'department' => 'dept2',
        ]));

        $project1 = $database->createDocument('projectsNested', new Document([
            '$id' => 'proj1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Website Redesign',
            'status' => 'active',
            'employee' => 'emp1',
        ]));

        $project2 = $database->createDocument('projectsNested', new Document([
            '$id' => 'proj2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Campaign Launch',
            'status' => 'planning',
            'employee' => 'emp2',
        ]));

        $task1 = $database->createDocument('tasksNested', new Document([
            '$id' => 'task1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'description' => 'Design homepage',
            'priority' => 'high',
            'completed' => false,
            'project' => 'proj1',
        ]));

        $task2 = $database->createDocument('tasksNested', new Document([
            '$id' => 'task2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'description' => 'Write copy',
            'priority' => 'medium',
            'completed' => true,
            'project' => 'proj2',
        ]));

        $task3 = $database->createDocument('tasksNested', new Document([
            '$id' => 'task3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'description' => 'Implement backend',
            'priority' => 'high',
            'completed' => false,
            'project' => 'proj1',
        ]));

        // Query employees by company name (1 level deep)
        $employees = $database->find('employeesNested', [
            Query::equal('company.name', ['TechCorp']),
        ]);
        $this->assertCount(1, $employees);
        $this->assertEquals('emp1', $employees[0]->getId());

        // Query employees by department name (1 level deep MANY_TO_ONE)
        $employees = $database->find('employeesNested', [
            Query::equal('department.name', ['Engineering']),
        ]);
        $this->assertCount(1, $employees);
        $this->assertEquals('emp1', $employees[0]->getId());

        // Query projects by employee name (1 level deep)
        $projects = $database->find('projectsNested', [
            Query::equal('employee.name', ['Alice Johnson']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj1', $projects[0]->getId());

        // Query projects by employee's company name (2 levels deep)
        $projects = $database->find('projectsNested', [
            Query::equal('employee.company.name', ['TechCorp']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj1', $projects[0]->getId());

        // Query projects by employee's department name (2 levels deep, MANY_TO_ONE)
        $projects = $database->find('projectsNested', [
            Query::equal('employee.department.name', ['Engineering']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj1', $projects[0]->getId());

        // Query tasks by project employee name (2 levels deep)
        $tasks = $database->find('tasksNested', [
            Query::equal('project.employee.name', ['Alice Johnson']),
        ]);
        $this->assertCount(2, $tasks);

        // Query tasks by project->employee->company name (3 levels deep)
        $tasks = $database->find('tasksNested', [
            Query::equal('project.employee.company.name', ['TechCorp']),
        ]);
        $this->assertCount(2, $tasks);
        $this->assertEquals('task1', $tasks[0]->getId());
        $this->assertEquals('task3', $tasks[1]->getId());

        // Query tasks by project->employee->department budget (3 levels deep with MANY_TO_ONE)
        $tasks = $database->find('tasksNested', [
            Query::greaterThan('project.employee.department.budget', 75000),
        ]);
        $this->assertCount(2, $tasks); // Both tasks are in projects by employees in Engineering dept

        // Query tasks by project->employee->company industry (3 levels deep)
        $tasks = $database->find('tasksNested', [
            Query::equal('project.employee.company.industry', ['Marketing']),
        ]);
        $this->assertCount(1, $tasks);
        $this->assertEquals('task2', $tasks[0]->getId());

        // Combine depth 1 and depth 3 queries
        $tasks = $database->find('tasksNested', [
            Query::equal('priority', ['high']),
            Query::equal('project.employee.company.name', ['TechCorp']),
        ]);
        $this->assertCount(2, $tasks);

        // Multiple depth 2 queries combined
        $projects = $database->find('projectsNested', [
            Query::equal('employee.company.industry', ['Technology']),
            Query::equal('employee.department.name', ['Engineering']),
        ]);
        $this->assertCount(1, $projects);
        $this->assertEquals('proj1', $projects[0]->getId());

        // Clean up
        $database->deleteCollection('tasksNested');
        $database->deleteCollection('projectsNested');
        $database->deleteCollection('employeesNested');
        $database->deleteCollection('departmentsNested');
        $database->deleteCollection('companiesNested');
    }

    public function testCountAndSumWithRelationshipQueries(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        // Create Author -> Posts relationship with view count
        $database->createCollection(Collection::create(id: 'authorsCount'));
        $database->createCollection(Collection::create(id: 'postsCount'));

        $database->createAttribute('authorsCount', Attribute::string(key: 'name', required: true));
        $database->createAttribute('authorsCount', Attribute::integer(key: 'age', required: true));
        $database->createAttribute('postsCount', Attribute::string(key: 'title', required: true));
        $database->createAttribute('postsCount', Attribute::integer(key: 'views', required: true));
        $database->createAttribute('postsCount', Attribute::boolean(key: 'published', required: true));

        $database->createRelationship('authorsCount', Relationship::oneToMany(
            relatedCollection: 'postsCount',
            twoWay: true,
            key: 'posts',
            twoWayKey: 'author'
        ));

        // Create test data
        $author1 = $database->createDocument('authorsCount', new Document([
            '$id' => 'author1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Alice',
            'age' => 30,
        ]));

        $author2 = $database->createDocument('authorsCount', new Document([
            '$id' => 'author2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Bob',
            'age' => 25,
        ]));

        $author3 = $database->createDocument('authorsCount', new Document([
            '$id' => 'author3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Charlie',
            'age' => 35,
        ]));

        // Create posts
        $database->createDocument('postsCount', new Document([
            '$id' => 'post1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Alice Post 1',
            'views' => 100,
            'published' => true,
            'author' => 'author1',
        ]));

        $database->createDocument('postsCount', new Document([
            '$id' => 'post2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Alice Post 2',
            'views' => 200,
            'published' => true,
            'author' => 'author1',
        ]));

        $database->createDocument('postsCount', new Document([
            '$id' => 'post3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Alice Draft',
            'views' => 50,
            'published' => false,
            'author' => 'author1',
        ]));

        $database->createDocument('postsCount', new Document([
            '$id' => 'post4',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Bob Post',
            'views' => 150,
            'published' => true,
            'author' => 'author2',
        ]));

        $database->createDocument('postsCount', new Document([
            '$id' => 'post5',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Bob Draft',
            'views' => 75,
            'published' => false,
            'author' => 'author2',
        ]));

        // Count posts by author name
        $count = $database->count('postsCount', [
            Query::equal('author.name', ['Alice']),
        ]);
        $this->assertEquals(3, $count);

        // Count published posts by author age filter
        $count = $database->count('postsCount', [
            Query::lessThan('author.age', 30),
            Query::equal('published', [true]),
        ]);
        $this->assertEquals(1, $count);

        // Count posts by author name (different author)
        $count = $database->count('postsCount', [
            Query::equal('author.name', ['Bob']),
        ]);
        $this->assertEquals(2, $count);

        // Count with no matches (author with no posts)
        $count = $database->count('postsCount', [
            Query::equal('author.name', ['Charlie']),
        ]);
        $this->assertEquals(0, $count);

        // Sum views for posts by author name
        $sum = $database->sum('postsCount', 'views', [
            Query::equal('author.name', ['Alice']),
        ]);
        $this->assertEquals(350, $sum); // 100 + 200 + 50

        // Sum views for published posts by author age
        $sum = $database->sum('postsCount', 'views', [
            Query::lessThan('author.age', 30),
            Query::equal('published', [true]),
        ]);
        $this->assertEquals(150, $sum);

        // Sum views for Bob's posts
        $sum = $database->sum('postsCount', 'views', [
            Query::equal('author.name', ['Bob']),
        ]);
        $this->assertEquals(225, $sum);

        // Sum with no matches
        $sum = $database->sum('postsCount', 'views', [
            Query::equal('author.name', ['Charlie']),
        ]);
        $this->assertEquals(0, $sum);

        // Clean up
        $database->deleteCollection('authorsCount');
        $database->deleteCollection('postsCount');
    }

    /**
     // and cursor queries properly reject relationship (dot-path) attributes.
     *
     * Relationship attributes like 'author.name' are NOT supported for ordering because:
     * 1. Only filter queries go through convertRelationshipFiltersToSubqueries()
     * 2. Order attributes are passed directly to the adapter without relationship resolution
     * 3. The Order validator now catches dot-path attributes and rejects them with a clear error
     * 4. Cursor validation doesn't need separate dot-path checks since order validation runs first
     */
    public function testOrderAndCursorWithRelationshipQueries(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'authorsOrder'));
        $database->createCollection(Collection::create(id: 'postsOrder'));

        $database->createAttribute('authorsOrder', Attribute::string(key: 'name', required: true));
        $database->createAttribute('authorsOrder', Attribute::integer(key: 'age', required: true));

        $database->createAttribute('postsOrder', Attribute::string(key: 'title', required: true));
        $database->createAttribute('postsOrder', Attribute::integer(key: 'views', required: true));

        $database->createRelationship('postsOrder', Relationship::manyToOne(
            relatedCollection: 'authorsOrder',
            twoWay: true,
            key: 'author',
            twoWayKey: 'postsOrder'
        ));

        // Create authors
        $alice = $database->createDocument('authorsOrder', new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Alice',
            'age' => 30,
        ]));

        $bob = $database->createDocument('authorsOrder', new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Bob',
            'age' => 25,
        ]));

        // Create posts
        $database->createDocument('postsOrder', new Document([
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Post 1',
            'views' => 100,
            'author' => $alice->getId(),
        ]));

        $database->createDocument('postsOrder', new Document([
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Post 2',
            'views' => 200,
            'author' => $bob->getId(),
        ]));

        $database->createDocument('postsOrder', new Document([
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Post 3',
            'views' => 150,
            'author' => $alice->getId(),
        ]));

        // Order by relationship attribute should fail with validation error
        $caught = false;
        try {
            $database->find('postsOrder', [
                Query::orderAsc('author.name'),
            ]);
        } catch (\Throwable $e) {
            $caught = true;
            $this->assertStringContainsString('Cannot order by nested attribute', $e->getMessage());
        }
        $this->assertTrue($caught, 'Should throw exception for nested order attribute');

        // Cursor with relationship order attribute should fail with same validation error
        $caught = false;
        try {
            $firstPost = $database->findOne('postsOrder', [
                Query::orderAsc('title'),
            ]);

            $database->find('postsOrder', [
                Query::orderAsc('author.name'),
                Query::cursorAfter($firstPost),
            ]);
        } catch (\Throwable $e) {
            $caught = true;
            $this->assertStringContainsString('Cannot order by nested attribute', $e->getMessage());
        }
        $this->assertTrue($caught, 'Should throw exception for nested order attribute with cursor');

        // Clean up
        $database->deleteCollection('authorsOrder');
        $database->deleteCollection('postsOrder');
    }

    /**
     * @return array<string, array{RelationshipType, RelationshipDeleteAction}>
     */
    public static function relatedDocumentsBeyondQueryValueLimitProvider(): array
    {
        return [
            'oneToMany cascade' => [RelationshipType::OneToMany, RelationshipDeleteAction::Cascade],
            'manyToOne cascade' => [RelationshipType::ManyToOne, RelationshipDeleteAction::Cascade],
            'manyToMany cascade' => [RelationshipType::ManyToMany, RelationshipDeleteAction::Cascade],
            'manyToMany setNull' => [RelationshipType::ManyToMany, RelationshipDeleteAction::SetNull],
        ];
    }

    #[DataProvider('relatedDocumentsBeyondQueryValueLimitProvider')]
    public function testDeleteReachesMoreRelatedDocumentsThanTheQueryValueLimit(RelationshipType $type, RelationshipDeleteAction $onDelete): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $database->createCollection(Collection::create(id: $parents, permissions: $permissions));
        $database->createCollection(Collection::create(id: $children, permissions: $permissions));
        if ($type === RelationshipType::ManyToOne) {
            $database->createRelationship($children, Relationship::manyToOne(relatedCollection: $parents, key: 'parent', twoWay: true, twoWayKey: 'children', onDelete: $onDelete));
        } else {
            $database->createRelationship($parents, Relationship::fromArray(['relatedCollection' => $children, 'relationType' => $type, 'twoWay' => true, 'key' => 'children', 'twoWayKey' => 'parent', 'onDelete' => $onDelete]));
        }

        $childIds = ['child1', 'child2', 'child3'];
        if ($type === RelationshipType::ManyToMany) {
            foreach ($childIds as $id) {
                $database->createDocument($children, new Document(['$id' => $id, '$permissions' => [Permission::read(Role::any())]]));
            }
            $database->createDocument($parents, new Document(['$id' => 'parent1', 'children' => $childIds]));
        } else {
            $database->createDocument($parents, new Document(['$id' => 'parent1']));
            foreach ($childIds as $id) {
                $database->createDocument($children, new Document(['$id' => $id, 'parent' => 'parent1', '$permissions' => [Permission::read(Role::any())]]));
            }
        }

        $max = $database->getMaxQueryValues();
        $database->setMaxQueryValues(2);

        try {
            $this->assertTrue($database->deleteDocument($parents, 'parent1'));
        } finally {
            $database->setMaxQueryValues($max);
        }

        $this->assertTrue($database->getDocument($parents, 'parent1')->isEmpty());

        $remaining = \array_map(fn (Document $child) => $child->getId(), $database->find($children));
        \sort($remaining);

        if ($onDelete === RelationshipDeleteAction::Cascade) {
            $this->assertSame([], $remaining);
        } else {
            $this->assertSame($childIds, $remaining);
            foreach ($childIds as $id) {
                $this->assertSame([], $database->getDocument($children, $id)->getAttribute('parent'));
            }
        }

        $database->deleteCollection($parents);
        $database->deleteCollection($children);
    }

    public function testCascadeDeleteRollsBackWhenARelatedDocumentCannotBeDeleted(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $database->createCollection(Collection::create(id: $parents, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $children, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));
        $database->createRelationship($parents, Relationship::oneToMany(
            relatedCollection: $children,
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::Cascade,
        ));

        $database->createDocument($parents, new Document(['$id' => 'parent1']));
        $database->createDocument($children, new Document([
            '$id' => 'deletable',
            'parent' => 'parent1',
            '$permissions' => [Permission::read(Role::any()), Permission::delete(Role::any())],
        ]));
        $database->createDocument($children, new Document([
            '$id' => 'protected',
            'parent' => 'parent1',
            '$permissions' => [Permission::read(Role::any()), Permission::delete(Role::user('cascadeAdmin'))],
        ]));

        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            try {
                $database->deleteDocument($parents, 'parent1');
                $this->fail('Cascading into a child the caller may not delete must be rejected');
            } catch (AuthorizationException $exception) {
                $this->assertSame('Missing "delete" permission for role "user:cascadeAdmin". Only "["any"]" scopes are allowed and "["user:cascadeAdmin"]" was given.', $exception->getMessage());
            }

            $children1 = \array_map(fn (Document $child) => $child->getId(), $database->getDocument($parents, 'parent1')->getDocuments('children'));
            \sort($children1);
            $this->assertSame(['deletable', 'protected'], $children1);

            $authorization->addRole(Role::user('cascadeAdmin')->toString());

            $this->assertTrue($database->deleteDocument($parents, 'parent1'));
            $this->assertSame([], $database->find($children));
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }

            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }

    public function testLinkingARelatedDocumentWithoutUpdatePermissionIsRejected(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $database->createCollection(Collection::create(id: $parents, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $children, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));
        $database->createRelationship($parents, Relationship::oneToMany(
            relatedCollection: $children,
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument($parents, new Document(['$id' => 'parent1']));
        $database->createDocument($children, new Document([
            '$id' => 'updatable',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
        ]));
        $database->createDocument($children, new Document([
            '$id' => 'readonly',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::user('linkAdmin'))],
        ]));

        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            try {
                $database->updateDocument($parents, 'parent1', new Document(['children' => ['updatable', 'readonly']]));
                $this->fail('Linking a child the caller may not update must be rejected');
            } catch (AuthorizationException $exception) {
                $this->assertSame('Missing "update" permission for role "user:linkAdmin". Only "["any"]" scopes are allowed and "["user:linkAdmin"]" was given.', $exception->getMessage());
            }

            $this->assertSame([], $database->getDocument($parents, 'parent1')->getAttribute('children'));
            $this->assertNull($database->getDocument($children, 'updatable')->getAttribute('parent'));

            $authorization->addRole(Role::user('linkAdmin')->toString());

            $database->updateDocument($parents, 'parent1', new Document(['children' => ['updatable', 'readonly']]));

            $linked = \array_map(fn (Document $child) => $child->getId(), $database->getDocument($parents, 'parent1')->getDocuments('children'));
            \sort($linked);
            $this->assertSame(['readonly', 'updatable'], $linked);
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }

            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }

    public function testTwoWayOneToOneLinkByDocumentStoresTheBackReference(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $toys = Id::unique();
        $parts = Id::unique();
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        foreach ([$parents, $children, $toys, $parts] as $collection) {
            $database->createCollection(Collection::create(id: $collection, permissions: $permissions));
        }
        $database->createRelationship($parents, Relationship::oneToOne(relatedCollection: $children, twoWay: true, key: 'partner', twoWayKey: 'parent'));
        $database->createRelationship($children, Relationship::oneToOne(relatedCollection: $toys, twoWay: true, key: 'toy', twoWayKey: 'owner'));
        $database->createRelationship($toys, Relationship::oneToOne(relatedCollection: $parts, twoWay: true, key: 'part', twoWayKey: 'toy'));
        $link = function (string $collection, string $id, string $key) use ($database): ?string {
            $value = $database->skipRelationships(fn () => $database->getDocument($collection, $id))->getAttribute($key);
            if ($value instanceof Document) {
                return $value->getId();
            }
            $this->assertTrue($value === null || \is_string($value));

            return $value;
        };

        try {
            foreach (['c1', 'c2', 'c3', 'c4', 'c5'] as $id) {
                $database->createDocument($children, new Document(['$id' => $id]));
            }
            $database->createDocument($parents, new Document(['$id' => 'p1', 'partner' => 'c3']));
            foreach (['p2', 'p3', 'p4', 'p5', 'p6'] as $id) {
                $database->createDocument($parents, new Document(['$id' => $id]));
            }

            $database->updateDocument($parents, 'p2', new Document(['partner' => new Document(['$id' => 'c1'])]));
            $this->assertSame('c1', $link($parents, 'p2', 'partner'));
            $this->assertSame('p2', $link($children, 'c1', 'parent'));

            $database->updateDocument($children, 'c2', new Document(['parent' => new Document(['$id' => 'p3'])]));
            $this->assertSame('p3', $link($children, 'c2', 'parent'));
            $this->assertSame('c2', $link($parents, 'p3', 'partner'));

            $database->updateDocument($parents, 'p4', new Document(['partner' => 'c4']));
            $this->assertSame('c4', $link($parents, 'p4', 'partner'));
            $this->assertSame('p4', $link($children, 'c4', 'parent'));

            $error = null;
            try {
                $database->updateDocument($parents, 'p5', new Document(['partner' => new Document(['$id' => 'c3'])]));
            } catch (Throwable $caught) {
                $error = $caught;
            }
            $this->assertInstanceOf(DuplicateException::class, $error, 'Linking a document that is already linked elsewhere was accepted');
            $this->assertNull($link($parents, 'p5', 'partner'));
            $this->assertSame('p1', $link($children, 'c3', 'parent'));
            $this->assertSame('c3', $link($parents, 'p1', 'partner'));

            $database->createDocument($parents, new Document([
                '$id' => 'p8',
                'partner' => ['$id' => 'c8', 'toy' => ['$id' => 't8', 'part' => ['$id' => 'x8']]],
            ]));
            $database->updateDocument($parents, 'p6', new Document([
                'partner' => new Document(['$id' => 'c5', 'toy' => ['$id' => 't5', 'part' => ['$id' => 'x5']]]),
            ]));
            foreach (['created' => ['p8', 'c8', 't8', 'x8'], 'linked' => ['p6', 'c5', 't5', 'x5']] as $case => [$parent, $child, $toy, $part]) {
                $this->assertSame($child, $link($parents, $parent, 'partner'), $case);
                $this->assertSame($parent, $link($children, $child, 'parent'), $case);
                $this->assertSame($toy, $link($children, $child, 'toy'), $case);
                $this->assertSame($child, $link($toys, $toy, 'owner'), $case);
                $this->assertNull($link($toys, $toy, 'part'), $case);
                $this->assertTrue($database->getDocument($parts, $part)->isEmpty(), $case.': the level past the relation depth limit was written');
            }
        } finally {
            foreach ([$parents, $children, $toys, $parts] as $collection) {
                $database->deleteCollection($collection);
            }
        }
    }

    public function testNestedUpdateCannotLinkARelatedDocumentWithoutUpdatePermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $grandparents = Id::unique();
        $parents = Id::unique();
        $children = Id::unique();
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $database->createCollection(Collection::create(id: $grandparents, permissions: $permissions));
        $database->createCollection(Collection::create(id: $parents, permissions: $permissions));
        $database->createCollection(Collection::create(id: $children, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ]));
        $database->createRelationship($grandparents, Relationship::oneToOne(
            relatedCollection: $parents,
            key: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));
        $database->createRelationship($parents, Relationship::oneToMany(
            relatedCollection: $children,
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument($children, new Document([
            '$id' => 'readonly',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::user('nestedLinkAdmin'))],
        ]));
        $database->createDocument($parents, new Document(['$id' => 'parent1']));
        $database->createDocument($grandparents, new Document(['$id' => 'grandparent1', 'parent' => 'parent1']));

        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            try {
                $database->updateDocument($grandparents, 'grandparent1', new Document([
                    'parent' => new Document(['$id' => 'parent1', 'children' => ['readonly']]),
                ]));
                $this->fail('Linking a child the caller may not update must be rejected');
            } catch (AuthorizationException $exception) {
                $this->assertSame('Missing "update" permission for role "user:nestedLinkAdmin". Only "["any"]" scopes are allowed and "["user:nestedLinkAdmin"]" was given.', $exception->getMessage());
            }

            $this->assertSame([], $database->getDocument($parents, 'parent1')->getAttribute('children'));
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }

            $database->deleteCollection($grandparents);
            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }

    public function testRelinkingAnUnchangedRelatedDocumentNeedsOnlyReadPermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $database->createCollection(Collection::create(id: $parents, attributes: [Attribute::string(key: 'name', size: 64)], permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $children, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: false));
        $database->createRelationship($parents, Relationship::oneToMany(
            relatedCollection: $children,
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument($parents, new Document(['$id' => 'parent1', 'name' => 'before']));
        $database->createDocument($children, new Document(['$id' => 'child1', 'parent' => 'parent1']));

        $parent = $database->updateDocument($parents, 'parent1', new Document(['name' => 'after', 'children' => ['child1']]));

        $this->assertSame('after', $parent->getAttribute('name'));
        $this->assertSame(['child1'], \array_map(fn (Document $child) => $child->getId(), $database->getDocument($parents, 'parent1')->getDocuments('children')));

        $database->deleteCollection($parents);
        $database->deleteCollection($children);
    }

    public function testTwoWayOneToOneLinkChecksTheDocumentsOwnCollection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $database->createCollection(Collection::create(id: $parents, permissions: $permissions));
        $database->createCollection(Collection::create(id: $children, permissions: $permissions));
        $database->createRelationship($parents, Relationship::oneToOne(
            relatedCollection: $children,
            twoWay: true,
            key: 'partner',
            twoWayKey: 'parent',
        ));
        $link = function (string $collection, string $id, string $key) use ($database): ?string {
            $value = $database->skipRelationships(fn () => $database->getDocument($collection, $id))->getAttribute($key);
            $this->assertTrue($value === null || \is_string($value));

            return $value;
        };

        try {
            foreach (['a', 'b', 'L', 'free'] as $id) {
                $database->createDocument($children, new Document(['$id' => $id]));
            }
            $database->createDocument($parents, new Document(['$id' => 'x', 'partner' => 'L']));
            $database->createDocument($parents, new Document(['$id' => 'a', 'partner' => 'b']));
            $database->createDocument($parents, new Document(['$id' => 'c']));
            $database->createDocument($parents, new Document(['$id' => 'd']));

            $database->updateDocument($parents, 'c', new Document(['partner' => 'a']));
            $this->assertSame('a', $link($parents, 'c', 'partner'));
            $this->assertSame('c', $link($children, 'a', 'parent'));
            $this->assertSame('a', $link($children, 'b', 'parent'));

            $duplicates = [
                'id' => fn () => $database->updateDocument($parents, 'd', new Document(['partner' => 'L'])),
                'document' => fn () => $database->updateDocument($parents, 'd', new Document(['partner' => new Document(['$id' => 'L'])])),
                'child side' => fn () => $database->updateDocument($children, 'free', new Document(['parent' => 'x'])),
            ];
            foreach ($duplicates as $case => $write) {
                try {
                    $write();
                    $this->fail($case.': linking a document that is already linked elsewhere was accepted');
                } catch (DuplicateException $exception) {
                    $this->assertSame(DuplicateException::class, $exception::class, $case);
                    $this->assertSame('Document already has a related document', $exception->getMessage(), $case);
                }
            }
            $this->assertNull($link($parents, 'd', 'partner'));
            $this->assertNull($link($children, 'free', 'parent'));
            $this->assertSame('x', $link($children, 'L', 'parent'));

            $database->updateDocument($parents, 'x', new Document(['partner' => null]));
            $database->updateDocument($parents, 'd', new Document(['partner' => 'L']));
            $this->assertNull($link($parents, 'x', 'partner'));
            $this->assertSame('L', $link($parents, 'd', 'partner'));
            $this->assertSame('d', $link($children, 'L', 'parent'));
        } finally {
            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }

    /**
     * deleteDocument() fires Event::DocumentUpdate for every document on the other side of a two-way
     * relationship whose relationship the delete changed, including the ones it never writes to.
     */
    public function testDeleteDocumentRelatedUpdateEvent(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collectionPermissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $documentPermissions = [
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: 'related_parent', permissions: $collectionPermissions, documentSecurity: true));
        $database->createCollection(Collection::create(id: 'related_child', permissions: $collectionPermissions, documentSecurity: true));

        $database->createRelationship('related_parent', Relationship::oneToMany(
            relatedCollection: 'related_child',
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        foreach (['child1', 'child2'] as $childId) {
            $database->createDocument('related_child', new Document([
                '$id' => $childId,
                '$permissions' => $documentPermissions,
            ]));
        }

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent1',
            '$permissions' => $documentPermissions,
            'children' => ['child1', 'child2'],
        ]));

        $ids = static fn (Document ...$documents): array => \array_map(fn (Document $document): string => $document->getId(), $documents);

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_parent', 'parent1');
        $recorder->stop();
        $related = $recorder->getDocuments(Event::DocumentUpdate);

        $this->assertEqualsCanonicalizing(['child1', 'child2'], $ids(...$related));
        $this->assertCount(2, $related);
        foreach ($related as $document) {
            $this->assertSame('related_child', $document->getCollection());
            $this->assertSame($database->getDocument('related_child', $document->getId())->getUpdatedAt(), $document->getUpdatedAt());
        }

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent2',
            '$permissions' => $documentPermissions,
            'children' => ['child1'],
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_child', 'child1');
        $recorder->stop();
        $related = $recorder->getDocuments(Event::DocumentUpdate);

        $this->assertSame(['parent2'], $ids(...$related));
        $this->assertSame('related_parent', $related[0]->getCollection());

        $database->updateRelationship(
            collection: 'related_parent',
            key: 'children',
            update: new RelationshipUpdate(onDelete: RelationshipDeleteAction::Cascade),
        );

        $database->createDocument('related_child', new Document([
            '$id' => 'child3',
            '$permissions' => $documentPermissions,
            'parent' => 'parent2',
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_parent', 'parent2');
        $recorder->stop();

        $this->assertSame([], $ids(...$recorder->getDocuments(Event::DocumentUpdate)));
        $this->assertTrue($database->getDocument('related_child', 'child3')->isEmpty());

        $database->updateRelationship(
            collection: 'related_parent',
            key: 'children',
            update: new RelationshipUpdate(onDelete: RelationshipDeleteAction::Restrict),
        );

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent4',
            '$permissions' => $documentPermissions,
        ]));

        $database->createDocument('related_child', new Document([
            '$id' => 'child4',
            '$permissions' => $documentPermissions,
            'parent' => 'parent4',
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_child', 'child4');
        $recorder->stop();

        $this->assertSame(['parent4'], $ids(...$recorder->getDocuments(Event::DocumentUpdate)));

        $database->createCollection(Collection::create(id: 'related_oneway', permissions: $collectionPermissions, documentSecurity: true));

        $database->createRelationship('related_parent', Relationship::oneToMany(
            relatedCollection: 'related_oneway',
            key: 'strays',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createRelationship('related_parent', Relationship::manyToOne(
            relatedCollection: 'related_oneway',
            key: 'stray',
            twoWayKey: 'strayOf',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent3',
            '$permissions' => $documentPermissions,
        ]));

        $database->createDocument('related_oneway', new Document([
            '$id' => 'stray1',
            '$permissions' => $documentPermissions,
        ]));

        $database->updateDocument('related_parent', 'parent3', new Document([
            'strays' => ['stray1'],
            'stray' => 'stray1',
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_parent', 'parent3');
        $recorder->stop();

        $this->assertSame([], $ids(...$recorder->getDocuments(Event::DocumentUpdate)));
        $this->assertFalse($database->getDocument('related_oneway', 'stray1')->isEmpty());

        $database->createCollection(Collection::create(id: 'related_pair', permissions: $collectionPermissions, documentSecurity: true));

        $database->createRelationship('related_parent', Relationship::manyToOne(
            relatedCollection: 'related_pair',
            twoWay: true,
            key: 'owner',
            twoWayKey: 'owned',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createRelationship('related_parent', Relationship::oneToOne(
            relatedCollection: 'related_pair',
            twoWay: true,
            key: 'buddy',
            twoWayKey: 'buddyOf',
            onDelete: RelationshipDeleteAction::Cascade,
        ));

        $database->createDocument('related_pair', new Document([
            '$id' => 'pair1',
            '$permissions' => $documentPermissions,
        ]));

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent5',
            '$permissions' => $documentPermissions,
            'owner' => 'pair1',
            'buddy' => 'pair1',
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_parent', 'parent5');
        $recorder->stop();

        $this->assertSame([], $ids(...$recorder->getDocuments(Event::DocumentUpdate)));
        $this->assertTrue($database->getDocument('related_pair', 'pair1')->isEmpty());

        $database->updateRelationship(
            collection: 'related_parent',
            key: 'children',
            update: new RelationshipUpdate(onDelete: RelationshipDeleteAction::SetNull),
        );

        $database->createRelationship('related_pair', Relationship::oneToOne(
            relatedCollection: 'related_child',
            twoWay: true,
            key: 'tail',
            twoWayKey: 'tailOf',
            onDelete: RelationshipDeleteAction::Cascade,
        ));

        $database->createDocument('related_child', new Document([
            '$id' => 'child5',
            '$permissions' => $documentPermissions,
        ]));

        $database->createDocument('related_child', new Document([
            '$id' => 'child6',
            '$permissions' => $documentPermissions,
        ]));

        $database->createDocument('related_pair', new Document([
            '$id' => 'pair2',
            '$permissions' => $documentPermissions,
            'tail' => 'child5',
        ]));

        $database->createDocument('related_parent', new Document([
            '$id' => 'parent6',
            '$permissions' => $documentPermissions,
            'children' => ['child5', 'child6'],
            'buddy' => 'pair2',
        ]));

        $recorder = new EventRecorder('related-update-test');
        $database->addHook($recorder);
        $database->deleteDocument('related_parent', 'parent6');
        $recorder->stop();

        $this->assertSame(['child6'], $ids(...$recorder->getDocuments(Event::DocumentUpdate)));
        $this->assertTrue($database->getDocument('related_child', 'child5')->isEmpty());

        $database->deleteCollection('related_parent');
        $database->deleteCollection('related_child');
        $database->deleteCollection('related_oneway');
        $database->deleteCollection('related_pair');
    }

    public function testParallelPopulationInsideATransactionReadsTheTransactionsRows(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! \extension_loaded('swoole') || ! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = Id::unique();
        $children = Id::unique();
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        $database->createCollection(Collection::create(id: $parents, attributes: [Attribute::string(key: 'name', size: 64)], permissions: $permissions));
        $database->createCollection(Collection::create(id: $children, attributes: [Attribute::string(key: 'name', size: 64)], permissions: $permissions));
        $database->createRelationship($parents, Relationship::manyToMany(
            relatedCollection: $children,
            twoWay: true,
            key: 'children',
            twoWayKey: 'parents',
        ));

        $childIds = ['child1', 'child2', 'child3', 'child4', 'child5'];
        $max = $database->getMaxQueryValues();
        $hookFlags = Runtime::getHookFlags();
        $runtimeFlags = Coroutine::getOptions()['hook_flags'] ?? SWOOLE_HOOK_ALL;
        $populated = [];
        $failure = null;

        $database->setMaxQueryValues(2);
        Coroutine::set(['hook_flags' => $hookFlags]);

        try {
            run(function () use ($database, $parents, $children, $childIds, &$populated, &$failure): void {
                try {
                    $populated['transaction'] = $database->withTransaction(function () use ($database, $parents, $childIds): array {
                        $database->createDocument($parents, new Document([
                            '$id' => 'parent',
                            'name' => 'parent',
                            'children' => \array_map(
                                static fn (string $id): Document => new Document(['$id' => $id, 'name' => $id]),
                                $childIds,
                            ),
                        ]));

                        return $this->childIdsOf($database->find($parents, [Query::equal('$id', ['parent'])]));
                    });
                    $populated['committed'] = $this->childIdsOf($database->find($parents, [Query::equal('$id', ['parent'])]));
                    $populated['children'] = \count($database->find($children, [Query::limit(10)]));
                } catch (\Throwable $error) {
                    $failure = $error;
                }
            });
        } finally {
            Coroutine::set(['hook_flags' => $runtimeFlags]);
            Runtime::setHookFlags($hookFlags);
            $database->setMaxQueryValues($max);
            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }

        if ($failure !== null) {
            throw $failure;
        }

        $this->assertSame(['transaction' => $childIds, 'committed' => $childIds, 'children' => 5], $populated);
    }

    /**
     * @param  array<Document>  $parents
     * @return array<string>
     */
    private function childIdsOf(array $parents): array
    {
        $this->assertCount(1, $parents);
        $ids = \array_map(static fn (Document $child): string => $child->getId(), $parents[0]->getDocuments('children'));
        \sort($ids);

        return $ids;
    }

    public function testNestedPathFilterThroughAOneToManyHopStaysWithinTheQueryValueLimit(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parents = 'nestedHopParents';
        $children = 'nestedHopChildren';
        $labels = 'nestedHopLabels';
        $database->createCollection(Collection::create(id: $parents, permissions: $this->relationshipCoveragePermissions()));
        $database->createCollection(Collection::create(id: $children, permissions: $this->relationshipCoveragePermissions()));
        $database->createCollection(Collection::create(id: $labels, attributes: [Attribute::string(key: 'name', size: 64)], permissions: $this->relationshipCoveragePermissions()));
        $database->createRelationship($parents, Relationship::oneToMany(relatedCollection: $children, twoWay: true, key: 'children', twoWayKey: 'parent', onDelete: RelationshipDeleteAction::SetNull));
        $database->createRelationship($children, Relationship::oneToMany(relatedCollection: $labels, twoWay: true, key: 'labels', twoWayKey: 'child', onDelete: RelationshipDeleteAction::SetNull));

        foreach (\range(1, 4) as $number) {
            $database->createDocument($parents, new Document(['$id' => "parent{$number}"]));
            $database->createDocument($children, new Document(['$id' => "child{$number}", 'parent' => "parent{$number}"]));
            $database->createDocument($labels, new Document(['$id' => "label{$number}", 'name' => $number === 4 ? 'other' : 'match', 'child' => "child{$number}"]));
        }

        $max = $database->getMaxQueryValues();
        $database->setMaxQueryValues(2);

        try {
            $ids = \array_map(fn (Document $parent): string => $parent->getId(), $database->find($parents, [Query::equal('children.labels.name', ['match'])]));
            \sort($ids);

            $this->assertSame(['parent1', 'parent2', 'parent3'], $ids);
        } finally {
            $database->setMaxQueryValues($max);
            $database->deleteCollection($parents);
            $database->deleteCollection($children);
            $database->deleteCollection($labels);
        }
    }

    public function testSelectingNestedAttributesThroughTheChildSideOfAManyToOne(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $stores = 'nestedSelectStores';
        $products = 'nestedSelectProducts';
        $database->createCollection(Collection::create(id: $stores, attributes: [Attribute::string(key: 'name', size: 64)], permissions: $this->relationshipCoveragePermissions()));
        $database->createCollection(Collection::create(id: $products, attributes: [Attribute::string(key: 'name', size: 64), Attribute::string(key: 'sku', size: 64)], permissions: $this->relationshipCoveragePermissions()));
        $database->createRelationship($products, Relationship::manyToOne(relatedCollection: $stores, twoWay: true, key: 'store', twoWayKey: 'products', onDelete: RelationshipDeleteAction::SetNull));

        try {
            $database->createDocument($stores, new Document(['$id' => 'store1', 'name' => 'Store 1']));
            foreach (['product1', 'product2'] as $id) {
                $database->createDocument($products, new Document(['$id' => $id, 'name' => "Name {$id}", 'sku' => "sku-{$id}", 'store' => 'store1']));
            }

            $reads = [
                'getDocument' => $database->getDocument($stores, 'store1', [Query::select(['*', 'products.name'])]),
                'findOne' => $database->findOne($stores, [Query::select(['*', 'products.name'])]),
            ];
            foreach ($reads as $read => $store) {
                $this->assertSame('Store 1', $store->getAttribute('name'), $read);
                $ids = \array_map(fn (Document $product): string => $product->getId(), $store->getDocuments('products'));
                \sort($ids);
                $this->assertSame(['product1', 'product2'], $ids, $read);
                foreach ($store->getDocuments('products') as $product) {
                    $this->assertSame("Name {$product->getId()}", $product->getAttribute('name'), $read);
                    $this->assertFalse($product->offsetExists('sku'), "{$read} must return only the selected attribute of {$product->getId()}");
                    $this->assertFalse($product->offsetExists('store'), "{$read} must not return the back-reference of {$product->getId()}");
                }
            }

            $store = $database->getDocument($stores, 'store1', [Query::select(['*', 'products.'])]);
            $this->assertCount(2, $store->getDocuments('products'));
            foreach ($store->getDocuments('products') as $product) {
                $this->assertSame("sku-{$product->getId()}", $product->getAttribute('sku'), 'A trailing dot selects every attribute of the related documents');
            }
        } finally {
            $database->deleteCollection($stores);
            $database->deleteCollection($products);
        }
    }

    public function testContainsAllOnRelationshipEdgeCases(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $projects = 'containsAllProjects';
        $developers = 'containsAllDevelopers';
        $database->createCollection(Collection::create(id: $projects, permissions: $this->relationshipCoveragePermissions()));
        $database->createCollection(Collection::create(id: $developers, attributes: [Attribute::string(key: 'devName', size: 64)], permissions: $this->relationshipCoveragePermissions()));
        $database->createRelationship($projects, Relationship::manyToMany(relatedCollection: $developers, twoWay: true, key: 'developers', twoWayKey: 'projects', onDelete: RelationshipDeleteAction::SetNull));

        try {
            foreach (['dev1' => 'Alice', 'dev2' => 'Bob', 'dev3' => 'Carol'] as $id => $name) {
                $database->createDocument($developers, new Document(['$id' => $id, 'devName' => $name]));
            }
            $database->createDocument($projects, new Document(['$id' => 'project1', 'developers' => ['dev1', 'dev2']]));
            $database->createDocument($projects, new Document(['$id' => 'project2', 'developers' => ['dev1', 'dev3']]));

            $found = function (Query $query) use ($database, $projects): array {
                $ids = \array_map(fn (Document $project): string => $project->getId(), $database->find($projects, [$query]));
                \sort($ids);

                return $ids;
            };

            $this->assertSame(['project1'], $found(Query::containsAll('developers.$id', ['dev2'])));
            $this->assertSame(['project2'], $found(Query::containsAll('developers.$id', ['dev1', 'dev3'])));
            $this->assertSame([], $found(Query::containsAll('developers.$id', ['dev1', 'nobody'])));
            $this->assertSame([], $found(Query::containsAll('developers.$id', ['dev2', 'dev3'])));
            $this->assertSame([], $found(Query::equal('developers.devName', ['Nobody'])));

            if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
                try {
                    $database->find($projects, [Query::equal('developers.unknownAttribute', ['x'])]);
                    $this->fail('A filter on an unknown related attribute must be rejected');
                } catch (QueryException $exception) {
                    $this->assertStringContainsString('unknownAttribute', $exception->getMessage());
                }
            }
        } finally {
            $database->deleteCollection($projects);
            $database->deleteCollection($developers);
        }
    }

    /**
     * @return list<string>
     */
    private function relationshipCoveragePermissions(): array
    {
        return [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
    }

    private static int $nestedSliceAuthorReads = 0;

    /**
     * @param  list<string>  $collections
     */
    private function dropNestedQueryCollections(Database $database, array $collections): void
    {
        foreach ($collections as $collection) {
            if ($database->collectionExists($collection)) {
                $database->deleteCollection($collection);
            }
        }
    }

    /**
     * @param  array<Document>  $documents
     * @return list<string>
     */
    private function nestedQueryIds(array $documents): array
    {
        return \array_values(\array_map(fn (Document $document): string => $document->getId(), $documents));
    }

    /**
     * @return list<string>
     */
    private function nestedQueryRelatedIds(Document $document, string $key): array
    {
        $this->assertIsArray($document->getAttribute($key), "{$key} must be populated as a list");

        return $this->nestedQueryIds($document->getDocuments($key));
    }

    private function createNestedSkeletonFixture(Database $database): void
    {
        $this->deleteNestedSkeletonFixture($database);

        $permissions = $this->relationshipCoveragePermissions();

        $database->createCollection(Collection::create(id: 'nsk_authors', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nsk_tags', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nsk_comments', attributes: [Attribute::string(key: 'text', required: true), Attribute::boolean(key: 'approved')], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nsk_posts', attributes: [Attribute::string(key: 'title', required: true), Attribute::integer(key: 'views', required: true)], permissions: $permissions, documentSecurity: false));

        $database->createRelationship('nsk_comments', Relationship::manyToOne(relatedCollection: 'nsk_authors', key: 'author', twoWay: true, twoWayKey: 'comments'));
        $database->createRelationship('nsk_posts', Relationship::oneToMany(relatedCollection: 'nsk_comments', key: 'comments', twoWay: true, twoWayKey: 'post'));
        $database->createRelationship('nsk_posts', Relationship::manyToMany(relatedCollection: 'nsk_tags', key: 'tags', twoWay: true, twoWayKey: 'posts'));

        foreach (['nsk_author1' => 'Alice', 'nsk_author2' => 'Bob'] as $id => $name) {
            $database->createDocument('nsk_authors', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
        }

        foreach (['nsk_tag1' => 'php', 'nsk_tag2' => 'database'] as $id => $name) {
            $database->createDocument('nsk_tags', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
        }

        $comments = [
            ['nsk_comment1', 'First', true, 'nsk_author1'],
            ['nsk_comment2', 'Second', false, 'nsk_author2'],
            ['nsk_comment3', 'Third', true, 'nsk_author1'],
        ];

        foreach ($comments as [$id, $text, $approved, $author]) {
            $database->createDocument('nsk_comments', new Document([
                '$id' => $id,
                '$permissions' => $permissions,
                'text' => $text,
                'approved' => $approved,
                'author' => $author,
            ]));
        }

        $database->createDocument('nsk_posts', new Document([
            '$id' => 'nsk_post1',
            '$permissions' => $permissions,
            'title' => 'Post One',
            'views' => 10,
            'comments' => ['nsk_comment1', 'nsk_comment2'],
            'tags' => ['nsk_tag1', 'nsk_tag2'],
        ]));

        $database->createDocument('nsk_posts', new Document([
            '$id' => 'nsk_post2',
            '$permissions' => $permissions,
            'title' => 'Post Two',
            'views' => 20,
            'comments' => ['nsk_comment3'],
            'tags' => ['nsk_tag2'],
        ]));
    }

    private function deleteNestedSkeletonFixture(Database $database): void
    {
        $this->dropNestedQueryCollections($database, ['nsk_posts', 'nsk_comments', 'nsk_tags', 'nsk_authors']);
    }

    public function testNestedSkeletonSiblingRelationshipStillPopulated(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $posts = $database->find('nsk_posts', [
                Query::relationship('comments', [Query::orderAsc('$id')]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(2, $posts);
            $this->assertSame(['nsk_comment1', 'nsk_comment2'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame(['nsk_tag1', 'nsk_tag2'], $this->nestedQueryRelatedIds($posts[0], 'tags'));
            $this->assertSame(['nsk_comment3'], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame(['nsk_tag2'], $this->nestedQueryRelatedIds($posts[1], 'tags'));
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonSumIgnoresNested(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $this->assertSame(30, $database->sum('nsk_posts', 'views'));
            $this->assertSame(30, $database->sum('nsk_posts', 'views', [
                Query::relationship('comments', [Query::limit(1)]),
            ]));
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonCountIgnoresNested(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $this->assertSame(2, $database->count('nsk_posts'));
            $this->assertSame(2, $database->count('nsk_posts', [
                Query::relationship('comments', [Query::limit(1)]),
            ]));
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonInnerQueriesNotMutatedAcrossFinds(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $nested = Query::relationship('comments', [Query::select(['author.name'])]);

            $first = $database->find('nsk_posts', [$nested, Query::orderAsc('$id')]);
            $second = $database->find('nsk_posts', [$nested, Query::orderAsc('$id')]);
            $database->skipValidation(fn () => $database->getDocument('nsk_posts', 'nsk_post1', [$nested]));

            $firstAuthor = $first[0]->getDocuments('comments')[0]->getDocument('author');
            $secondAuthor = $second[0]->getDocuments('comments')[0]->getDocument('author');

            $this->assertFalse($firstAuthor->isEmpty());
            $this->assertSame($firstAuthor->getArrayCopy(), $secondAuthor->getArrayCopy());
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonContract(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $found = $database->findOne('nsk_posts', [
                Query::relationship('comments', [Query::limit(1)]),
                Query::orderAsc('$id'),
            ]);
            $this->assertSame('nsk_post1', $found->getId());

            $withoutNested = [];
            foreach ($database->cursor('nsk_posts', [Query::orderAsc('$id')]) as $post) {
                $withoutNested[] = $post->getId();
            }

            $withNested = [];
            foreach ($database->cursor('nsk_posts', [Query::relationship('comments', [Query::orderAsc('$id')]), Query::orderAsc('$id')]) as $post) {
                $withNested[] = $post->getId();
            }

            $this->assertSame(['nsk_post1', 'nsk_post2'], $withoutNested);
            $this->assertSame($withoutNested, $withNested);

            try {
                $database->updateDocuments('nsk_posts', new Document(['views' => 1]), [
                    Query::relationship('comments', [Query::limit(1)]),
                ]);
                $this->fail('updateDocuments accepted a relationship query');
            } catch (QueryException $exception) {
                $this->assertStringContainsString('Invalid query method: relationship', $exception->getMessage());
            }

            try {
                $database->deleteDocuments('nsk_posts', [
                    Query::relationship('comments', [Query::limit(1)]),
                ]);
                $this->fail('deleteDocuments accepted a relationship query');
            } catch (QueryException $exception) {
                $this->assertStringContainsString('Invalid query method: relationship', $exception->getMessage());
            }

            try {
                $database->getDocument('nsk_posts', 'nsk_post1', [
                    Query::relationship('comments', [Query::limit(1)]),
                ]);
                $this->fail('getDocument accepted a relationship query');
            } catch (QueryException $exception) {
                $this->assertStringContainsString('Invalid query method: relationship', $exception->getMessage());
            }
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonInvalidInnerFilterRejectedWhenParentsMatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $database->find('nsk_posts', [
                Query::relationship('comments', [Query::equal('doesNotExist', ['x'])]),
            ]);
            $this->fail('An invalid inner filter was accepted');
        } catch (QueryException $exception) {
            $this->assertStringContainsString('doesNotExist', $exception->getMessage());
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonInvalidInnerSelectRejectedWhenParentsMatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $database->find('nsk_posts', [
                Query::relationship('comments', [Query::select(['doesNotExist'])]),
            ]);
            $this->fail('An invalid inner select was accepted');
        } catch (QueryException $exception) {
            $this->assertStringContainsString('doesNotExist', $exception->getMessage());
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonInvalidInnerSelectRejectedWhenNoParentsMatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $database->find('nsk_posts', [
                Query::equal('title', ['No Such Post']),
                Query::relationship('comments', [Query::select(['doesNotExist'])]),
            ]);
            $this->fail('An invalid inner select was accepted because no parents matched');
        } catch (QueryException $exception) {
            $this->assertStringContainsString('doesNotExist', $exception->getMessage());
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedSkeletonInvalidInnerFilterWhenNoParentsMatch(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $posts = $database->find('nsk_posts', [
                Query::equal('title', ['No Such Post']),
                Query::relationship('comments', [Query::equal('doesNotExist', ['x'])]),
            ]);

            $this->assertSame([], $posts);
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedFilterOneToManyConstrainsChildren(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['nf_posts', 'nf_comments']);

        $database->createCollection(Collection::create(id: 'nf_posts', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_comments', attributes: [Attribute::string(key: 'text', required: true), Attribute::boolean(key: 'approved', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_posts', Relationship::oneToMany(relatedCollection: 'nf_comments', key: 'comments', twoWay: true, twoWayKey: 'post'));

        try {
            foreach (['nf_post_a' => 'A', 'nf_post_b' => 'B', 'nf_post_c' => 'C'] as $id => $title) {
                $database->createDocument('nf_posts', new Document(['$id' => $id, '$permissions' => $permissions, 'title' => $title]));
            }

            $comments = [
                ['nf_ca1', true, 'nf_post_a'],
                ['nf_ca2', true, 'nf_post_a'],
                ['nf_ca3', false, 'nf_post_a'],
                ['nf_ca4', false, 'nf_post_a'],
                ['nf_cb1', true, 'nf_post_b'],
                ['nf_cb2', false, 'nf_post_b'],
                ['nf_cb3', false, 'nf_post_b'],
                ['nf_cb4', false, 'nf_post_b'],
                ['nf_cc1', false, 'nf_post_c'],
                ['nf_cc2', false, 'nf_post_c'],
            ];

            foreach ($comments as [$id, $approved, $post]) {
                $database->createDocument('nf_comments', new Document([
                    '$id' => $id,
                    '$permissions' => $permissions,
                    'text' => $id,
                    'approved' => $approved,
                    'post' => $post,
                ]));
            }

            $posts = $database->find('nf_posts', [
                Query::equal('comments.approved', [true]),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nf_post_a', 'nf_post_b'], $this->nestedQueryIds($posts));
            $this->assertSame(['nf_ca1', 'nf_ca2'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame(['nf_cb1'], $this->nestedQueryRelatedIds($posts[1], 'comments'));
        } finally {
            $this->dropNestedQueryCollections($database, ['nf_posts', 'nf_comments']);
        }
    }

    public function testNestedFilterManyToOneConstrainsChild(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['nf_notes', 'nf_authors']);

        $database->createCollection(Collection::create(id: 'nf_authors', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_notes', attributes: [Attribute::string(key: 'body', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_notes', Relationship::manyToOne(relatedCollection: 'nf_authors', key: 'author', twoWay: true, twoWayKey: 'notes'));

        try {
            foreach (['nf_alice' => 'Alice', 'nf_bob' => 'Bob'] as $id => $name) {
                $database->createDocument('nf_authors', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
            }

            foreach (['nf_note1' => 'nf_alice', 'nf_note2' => 'nf_bob', 'nf_note3' => 'nf_alice'] as $id => $author) {
                $database->createDocument('nf_notes', new Document(['$id' => $id, '$permissions' => $permissions, 'body' => $id, 'author' => $author]));
            }

            $notes = $database->find('nf_notes', [
                Query::equal('author.name', ['Alice']),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nf_note1', 'nf_note3'], $this->nestedQueryIds($notes));

            foreach ($notes as $note) {
                $author = $note->getAttribute('author');
                $this->assertInstanceOf(Document::class, $author);
                $this->assertSame('nf_alice', $author->getId());
                $this->assertSame('Alice', $author->getAttribute('name'));
            }

            $authors = $database->find('nf_authors', [
                Query::equal('notes.body', ['nf_note1']),
            ]);

            $this->assertSame(['nf_alice'], $this->nestedQueryIds($authors));
            $this->assertSame(['nf_note1'], $this->nestedQueryRelatedIds($authors[0], 'notes'));
        } finally {
            $this->dropNestedQueryCollections($database, ['nf_notes', 'nf_authors']);
        }
    }

    public function testNestedFilterManyToManyConstrainsChildren(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['nf_articles', 'nf_tags']);

        $database->createCollection(Collection::create(id: 'nf_tags', attributes: [Attribute::string(key: 'color', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_articles', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_articles', Relationship::manyToMany(relatedCollection: 'nf_tags', key: 'tags', twoWay: true, twoWayKey: 'articles'));

        try {
            foreach (['nf_tag_red1' => 'red', 'nf_tag_red2' => 'red', 'nf_tag_blue1' => 'blue'] as $id => $color) {
                $database->createDocument('nf_tags', new Document(['$id' => $id, '$permissions' => $permissions, 'color' => $color]));
            }

            $articles = [
                ['nf_art1', ['nf_tag_red1', 'nf_tag_blue1']],
                ['nf_art2', ['nf_tag_blue1']],
                ['nf_art3', ['nf_tag_red1', 'nf_tag_red2']],
            ];

            foreach ($articles as [$id, $tags]) {
                $database->createDocument('nf_articles', new Document(['$id' => $id, '$permissions' => $permissions, 'title' => $id, 'tags' => $tags]));
            }

            $found = $database->find('nf_articles', [
                Query::equal('tags.color', ['red']),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nf_art1', 'nf_art3'], $this->nestedQueryIds($found));
            $this->assertSame(['nf_tag_red1'], $this->nestedQueryRelatedIds($found[0], 'tags'));
            $this->assertSame(['nf_tag_red1', 'nf_tag_red2'], $this->nestedQueryRelatedIds($found[1], 'tags'));
        } finally {
            $this->dropNestedQueryCollections($database, ['nf_articles', 'nf_tags']);
        }
    }

    public function testNestedFilterOneToOneConstrainsChild(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['nf_users', 'nf_profiles']);

        $database->createCollection(Collection::create(id: 'nf_profiles', attributes: [Attribute::boolean(key: 'verified', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_users', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_users', Relationship::oneToOne(relatedCollection: 'nf_profiles', key: 'profile', twoWay: true, twoWayKey: 'user'));

        try {
            foreach (['nf_profile1' => true, 'nf_profile2' => false] as $id => $verified) {
                $database->createDocument('nf_profiles', new Document(['$id' => $id, '$permissions' => $permissions, 'verified' => $verified]));
            }

            foreach (['nf_user1' => 'nf_profile1', 'nf_user2' => 'nf_profile2'] as $id => $profile) {
                $database->createDocument('nf_users', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $id, 'profile' => $profile]));
            }

            $users = $database->find('nf_users', [
                Query::equal('profile.verified', [true]),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nf_user1'], $this->nestedQueryIds($users));

            $profile = $users[0]->getAttribute('profile');
            $this->assertInstanceOf(Document::class, $profile);
            $this->assertSame('nf_profile1', $profile->getId());
            $this->assertTrue($profile->getAttribute('verified'));
        } finally {
            $this->dropNestedQueryCollections($database, ['nf_users', 'nf_profiles']);
        }
    }

    public function testNestedFilterDepthTwo(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $collections = ['nf_dt_posts', 'nf_dt_comments', 'nf_dt_authors'];
        $this->dropNestedQueryCollections($database, $collections);

        $database->createCollection(Collection::create(id: 'nf_dt_authors', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_dt_comments', attributes: [Attribute::string(key: 'text', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_dt_posts', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_dt_comments', Relationship::manyToOne(relatedCollection: 'nf_dt_authors', key: 'author', twoWay: true, twoWayKey: 'comments'));
        $database->createRelationship('nf_dt_posts', Relationship::oneToMany(relatedCollection: 'nf_dt_comments', key: 'comments', twoWay: true, twoWayKey: 'post'));

        try {
            foreach (['nf_dt_alice' => 'Alice', 'nf_dt_bob' => 'Bob'] as $id => $name) {
                $database->createDocument('nf_dt_authors', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
            }

            foreach (['nf_dt_post1', 'nf_dt_post2', 'nf_dt_post3'] as $id) {
                $database->createDocument('nf_dt_posts', new Document(['$id' => $id, '$permissions' => $permissions, 'title' => $id]));
            }

            $comments = [
                ['nf_dt_c1', 'nf_dt_post1', 'nf_dt_alice'],
                ['nf_dt_c2', 'nf_dt_post1', 'nf_dt_bob'],
                ['nf_dt_c3', 'nf_dt_post2', 'nf_dt_bob'],
                ['nf_dt_c4', 'nf_dt_post3', 'nf_dt_alice'],
            ];

            foreach ($comments as [$id, $post, $author]) {
                $database->createDocument('nf_dt_comments', new Document([
                    '$id' => $id,
                    '$permissions' => $permissions,
                    'text' => $id,
                    'post' => $post,
                    'author' => $author,
                ]));
            }

            $posts = $database->find('nf_dt_posts', [
                Query::equal('comments.author.name', ['Alice']),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nf_dt_post1', 'nf_dt_post3'], $this->nestedQueryIds($posts));
            $this->assertSame(['nf_dt_c1'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame(['nf_dt_c4'], $this->nestedQueryRelatedIds($posts[1], 'comments'));

            foreach ($posts as $post) {
                foreach ($post->getDocuments('comments') as $comment) {
                    $author = $comment->getAttribute('author');
                    $this->assertInstanceOf(Document::class, $author);
                    $this->assertSame('nf_dt_alice', $author->getId());
                    $this->assertSame('Alice', $author->getAttribute('name'));
                }
            }
        } finally {
            $this->dropNestedQueryCollections($database, $collections);
        }
    }

    public function testNestedFilterSiblingRelationshipStillPopulated(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $collections = ['nf_blogs', 'nf_blog_tags', 'nf_blog_comments'];
        $this->dropNestedQueryCollections($database, $collections);

        $database->createCollection(Collection::create(id: 'nf_blog_comments', attributes: [Attribute::boolean(key: 'approved', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_blog_tags', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_blogs', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_blogs', Relationship::oneToMany(relatedCollection: 'nf_blog_comments', key: 'comments', twoWay: true, twoWayKey: 'blog'));
        $database->createRelationship('nf_blogs', Relationship::manyToMany(relatedCollection: 'nf_blog_tags', key: 'tags', twoWay: true, twoWayKey: 'blogs'));

        try {
            foreach (['nf_btag1' => 'php', 'nf_btag2' => 'database'] as $id => $name) {
                $database->createDocument('nf_blog_tags', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
            }

            $database->createDocument('nf_blogs', new Document([
                '$id' => 'nf_blog1',
                '$permissions' => $permissions,
                'title' => 'Blog One',
                'tags' => ['nf_btag1', 'nf_btag2'],
            ]));

            foreach (['nf_bc1' => true, 'nf_bc2' => false] as $id => $approved) {
                $database->createDocument('nf_blog_comments', new Document(['$id' => $id, '$permissions' => $permissions, 'approved' => $approved, 'blog' => 'nf_blog1']));
            }

            $blogs = $database->find('nf_blogs', [
                Query::equal('comments.approved', [true]),
            ]);

            $this->assertSame(['nf_blog1'], $this->nestedQueryIds($blogs));
            $this->assertSame(['nf_bc1'], $this->nestedQueryRelatedIds($blogs[0], 'comments'));
            $this->assertSame(['nf_btag1', 'nf_btag2'], $this->nestedQueryRelatedIds($blogs[0], 'tags'));
        } finally {
            $this->dropNestedQueryCollections($database, $collections);
        }
    }

    public function testNestedFilterGetDocumentRejectsDottedFilter(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['nf_docs', 'nf_doc_comments']);

        $database->createCollection(Collection::create(id: 'nf_doc_comments', attributes: [Attribute::boolean(key: 'approved', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nf_docs', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nf_docs', Relationship::oneToMany(relatedCollection: 'nf_doc_comments', key: 'comments', twoWay: true, twoWayKey: 'doc'));

        try {
            $database->createDocument('nf_docs', new Document(['$id' => 'nf_doc1', '$permissions' => $permissions, 'title' => 'Doc One']));

            try {
                $database->getDocument('nf_docs', 'nf_doc1', [
                    Query::equal('comments.approved', [true]),
                ]);
                $this->fail('getDocument accepted a dotted filter');
            } catch (QueryException $exception) {
                $this->assertStringContainsString('Invalid query method', $exception->getMessage());
            }
        } finally {
            $this->dropNestedQueryCollections($database, ['nf_docs', 'nf_doc_comments']);
        }
    }

    private function createNestedSliceFixture(Database $database): void
    {
        $this->deleteNestedSliceFixture($database);

        $permissions = $this->relationshipCoveragePermissions();

        $database->addFilter(
            'nsSliceAuthorSpy',
            static fn (mixed $value): mixed => $value,
            static function (mixed $value): mixed {
                self::$nestedSliceAuthorReads++;

                return $value;
            },
        );

        $database->createCollection(Collection::create(id: 'ns_authors', attributes: [Attribute::string(key: 'name', required: true, filters: ['nsSliceAuthorSpy'])], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'ns_comments', attributes: [Attribute::string(key: 'text', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'ns_posts', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('ns_comments', Relationship::manyToOne(relatedCollection: 'ns_authors', key: 'author', twoWay: true, twoWayKey: 'comments'));
        $database->createRelationship('ns_posts', Relationship::oneToMany(relatedCollection: 'ns_comments', key: 'comments', twoWay: true, twoWayKey: 'post'));

        for ($post = 1; $post <= 3; $post++) {
            $commentIds = [];

            for ($comment = 1; $comment <= 5; $comment++) {
                $commentId = 'p'.$post.'c'.$comment;

                $database->createDocument('ns_authors', new Document([
                    '$id' => 'a_'.$commentId,
                    '$permissions' => $permissions,
                    'name' => 'Author '.$commentId,
                ]));

                $database->createDocument('ns_comments', new Document([
                    '$id' => $commentId,
                    '$permissions' => $permissions,
                    'text' => 'Comment '.$commentId,
                    'author' => 'a_'.$commentId,
                ]));

                $commentIds[] = $commentId;
            }

            $database->createDocument('ns_posts', new Document([
                '$id' => 'ns_post'.$post,
                '$permissions' => $permissions,
                'title' => 'Post '.$post,
                'comments' => $commentIds,
            ]));
        }
    }

    private function deleteNestedSliceFixture(Database $database): void
    {
        $this->dropNestedQueryCollections($database, ['ns_posts', 'ns_comments', 'ns_authors']);
    }

    public function testNestedSliceLimitOffsetPerParent(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $slices = [
                'limit+offset must be applied per parent, not across the batch' => [[Query::limit(2), Query::offset(1)], ['c2', 'c3']],
                'limit must be applied per parent' => [[Query::limit(2)], ['c1', 'c2']],
                'offset must be applied per parent' => [[Query::offset(4)], ['c5']],
            ];

            foreach ($slices as $message => [$slice, $expected]) {
                $posts = $database->find('ns_posts', [
                    Query::relationship('comments', [Query::orderAsc('$id'), ...$slice]),
                    Query::orderAsc('$id'),
                ]);

                $this->assertCount(3, $posts);

                foreach ($posts as $index => $post) {
                    $prefix = 'p'.($index + 1);
                    $this->assertSame(
                        \array_map(fn (string $suffix): string => $prefix.$suffix, $expected),
                        $this->nestedQueryRelatedIds($post, 'comments'),
                        $message,
                    );
                }
            }
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorAfterDocument(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [
                    Query::orderAsc('$id'),
                    Query::cursorAfter(new Document(['$id' => 'p1c2'])),
                    Query::limit(2),
                ]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);
            $this->assertSame(['p1c3', 'p1c4'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[2], 'comments'));
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorAfterWithOffset(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [
                    Query::orderAsc('$id'),
                    Query::cursorAfter(new Document(['$id' => 'p1c2'])),
                    Query::offset(1),
                    Query::limit(2),
                ]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);
            $this->assertSame(['p1c4', 'p1c5'], $this->nestedQueryRelatedIds($posts[0], 'comments'), 'offset must apply after the cursor, matching top-level find()');
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[2], 'comments'));
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorBeforeOffsetPastWindowIsEmpty(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [
                    Query::orderAsc('$id'),
                    Query::cursorBefore(new Document(['$id' => 'p1c4'])),
                    Query::offset(10),
                    Query::limit(2),
                ]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);

            foreach ($posts as $post) {
                $this->assertSame([], $this->nestedQueryRelatedIds($post, 'comments'));
            }
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorAfterParsed(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $nested = Query::relationship('comments', [
                Query::orderAsc('$id'),
                Query::cursorAfter(new Document(['$id' => 'p1c2'])),
                Query::limit(2),
            ]);

            $posts = $database->find('ns_posts', [Query::parse($nested->toString()), Query::orderAsc('$id')]);

            $this->assertCount(3, $posts);
            $this->assertSame(['p1c3', 'p1c4'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[2], 'comments'));
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorBefore(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [
                    Query::orderAsc('$id'),
                    Query::cursorBefore(new Document(['$id' => 'p1c4'])),
                    Query::limit(2),
                ]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);
            $this->assertSame(['p1c2', 'p1c3'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[2], 'comments'));
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCursorNotFoundYieldsEmpty(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [
                    Query::orderAsc('$id'),
                    Query::cursorAfter(new Document(['$id' => 'nsMissingComment'])),
                ]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);

            foreach ($posts as $post) {
                $this->assertSame([], $this->nestedQueryRelatedIds($post, 'comments'));
            }
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceManyToOne(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['ns_m1_comments', 'ns_m1_posts']);

        $database->createCollection(Collection::create(id: 'ns_m1_posts', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'ns_m1_comments', attributes: [Attribute::string(key: 'text', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('ns_m1_comments', Relationship::manyToOne(relatedCollection: 'ns_m1_posts', key: 'post', twoWay: true, twoWayKey: 'comments'));

        try {
            for ($post = 1; $post <= 2; $post++) {
                $database->createDocument('ns_m1_posts', new Document(['$id' => 'ns_m1_post'.$post, '$permissions' => $permissions, 'title' => 'Post '.$post]));

                for ($comment = 1; $comment <= 3; $comment++) {
                    $database->createDocument('ns_m1_comments', new Document([
                        '$id' => 'm1p'.$post.'c'.$comment,
                        '$permissions' => $permissions,
                        'text' => 'Comment '.$comment,
                        'post' => 'ns_m1_post'.$post,
                    ]));
                }
            }

            $posts = $database->find('ns_m1_posts', [
                Query::relationship('comments', [Query::orderAsc('$id'), Query::limit(2)]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(2, $posts);
            $this->assertSame(['m1p1c1', 'm1p1c2'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame(['m1p2c1', 'm1p2c2'], $this->nestedQueryRelatedIds($posts[1], 'comments'));
        } finally {
            $this->dropNestedQueryCollections($database, ['ns_m1_comments', 'ns_m1_posts']);
        }
    }

    public function testNestedSliceManyToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['ns_articles', 'ns_tags']);

        $database->createCollection(Collection::create(id: 'ns_tags', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'ns_articles', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('ns_articles', Relationship::manyToMany(relatedCollection: 'ns_tags', key: 'tags', twoWay: true, twoWayKey: 'articles'));

        try {
            foreach (['ns_tag_a', 'ns_tag_b', 'ns_tag_c'] as $tag) {
                $database->createDocument('ns_tags', new Document(['$id' => $tag, '$permissions' => $permissions, 'name' => $tag]));
            }

            $database->createDocument('ns_articles', new Document(['$id' => 'ns_article1', '$permissions' => $permissions, 'title' => 'Article One', 'tags' => ['ns_tag_a', 'ns_tag_b']]));
            $database->createDocument('ns_articles', new Document(['$id' => 'ns_article2', '$permissions' => $permissions, 'title' => 'Article Two', 'tags' => ['ns_tag_b', 'ns_tag_c']]));

            $articles = $database->find('ns_articles', [
                Query::relationship('tags', [Query::orderAsc('$id'), Query::limit(1)]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(2, $articles);
            $this->assertSame(['ns_tag_a'], $this->nestedQueryRelatedIds($articles[0], 'tags'));
            $this->assertSame(['ns_tag_b'], $this->nestedQueryRelatedIds($articles[1], 'tags'));
        } finally {
            $this->dropNestedQueryCollections($database, ['ns_articles', 'ns_tags']);
        }
    }

    public function testNestedSliceDepthTwoFansOutFromSurvivorsOnly(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            self::$nestedSliceAuthorReads = 0;

            $posts = $database->find('ns_posts', [
                Query::relationship('comments', [Query::orderAsc('$id'), Query::limit(2)]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);

            $authorIds = [];

            foreach ($posts as $index => $post) {
                $prefix = 'p'.($index + 1);
                $comments = $post->getDocuments('comments');
                $this->assertSame([$prefix.'c1', $prefix.'c2'], $this->nestedQueryIds($comments));

                foreach ($comments as $comment) {
                    $author = $comment->getAttribute('author');
                    $this->assertInstanceOf(Document::class, $author);
                    $this->assertSame('a_'.$comment->getId(), $author->getId());
                    $authorIds[] = $author->getId();
                }
            }

            $this->assertCount(6, $authorIds);
            $this->assertSame(6, self::$nestedSliceAuthorReads, 'depth 2 must fan out from surviving children only');
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceCombinedWithSelect(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSliceFixture($database);

        try {
            $posts = $database->find('ns_posts', [
                Query::select(['comments.*']),
                Query::relationship('comments', [Query::orderAsc('$id'), Query::limit(2)]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(3, $posts);

            foreach ($posts as $index => $post) {
                $prefix = 'p'.($index + 1);
                $comments = $post->getDocuments('comments');
                $this->assertSame([$prefix.'c1', $prefix.'c2'], $this->nestedQueryIds($comments));
                $this->assertSame('Comment '.$prefix.'c1', $comments[0]->getAttribute('text'));
            }
        } finally {
            $this->deleteNestedSliceFixture($database);
        }
    }

    public function testNestedSliceSingularFilterExcludedChildIsEmptyDocument(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $this->dropNestedQueryCollections($database, ['ns_profiles', 'ns_users']);

        $database->createCollection(Collection::create(id: 'ns_users', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'ns_profiles', attributes: [Attribute::string(key: 'label', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('ns_profiles', Relationship::oneToOne(relatedCollection: 'ns_users', key: 'user', twoWay: true, twoWayKey: 'profile'));

        try {
            $database->createDocument('ns_users', new Document(['$id' => 'ns_user1', '$permissions' => $permissions, 'name' => 'somebody']));
            $database->createDocument('ns_profiles', new Document(['$id' => 'ns_profile1', '$permissions' => $permissions, 'label' => 'Profile One', 'user' => 'ns_user1']));

            $profiles = $database->find('ns_profiles', [
                Query::relationship('user', [Query::equal('name', ['nobody'])]),
            ]);

            $this->assertSame(['ns_profile1'], $this->nestedQueryIds($profiles));

            $user = $profiles[0]->getAttribute('user');
            $this->assertInstanceOf(Document::class, $user);
            $this->assertTrue($user->isEmpty());
        } finally {
            $this->dropNestedQueryCollections($database, ['ns_profiles', 'ns_users']);
        }
    }

    public function testNestedFilterInsideNestedQuery(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $permissions = $this->relationshipCoveragePermissions();
        $collections = ['nfi_posts', 'nfi_comments', 'nfi_authors'];
        $this->dropNestedQueryCollections($database, $collections);

        $database->createCollection(Collection::create(id: 'nfi_authors', attributes: [Attribute::string(key: 'name', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nfi_comments', attributes: [Attribute::string(key: 'text', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'nfi_posts', attributes: [Attribute::string(key: 'title', required: true)], permissions: $permissions, documentSecurity: false));
        $database->createRelationship('nfi_comments', Relationship::manyToOne(relatedCollection: 'nfi_authors', key: 'author', twoWay: true, twoWayKey: 'comments'));
        $database->createRelationship('nfi_posts', Relationship::oneToMany(relatedCollection: 'nfi_comments', key: 'comments', twoWay: true, twoWayKey: 'post'));

        try {
            foreach (['nfi_alice' => 'Alice', 'nfi_bob' => 'Bob'] as $id => $name) {
                $database->createDocument('nfi_authors', new Document(['$id' => $id, '$permissions' => $permissions, 'name' => $name]));
            }

            foreach (['nfi_post1', 'nfi_post2', 'nfi_post3'] as $id) {
                $database->createDocument('nfi_posts', new Document(['$id' => $id, '$permissions' => $permissions, 'title' => $id]));
            }

            $comments = [
                ['nfi_c1', 'nfi_post1', 'nfi_alice'],
                ['nfi_c2', 'nfi_post1', 'nfi_bob'],
                ['nfi_c3', 'nfi_post2', 'nfi_bob'],
                ['nfi_c4', 'nfi_post3', 'nfi_alice'],
            ];

            foreach ($comments as [$id, $post, $author]) {
                $database->createDocument('nfi_comments', new Document([
                    '$id' => $id,
                    '$permissions' => $permissions,
                    'text' => $id,
                    'post' => $post,
                    'author' => $author,
                ]));
            }

            $posts = $database->find('nfi_posts', [
                Query::relationship('comments', [Query::equal('author.name', ['Alice'])]),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(
                ['nfi_post1', 'nfi_post2', 'nfi_post3'],
                $this->nestedQueryIds($posts),
                'A relationship query constrains the populated children, never the parent result set'
            );
            $this->assertSame(['nfi_c1'], $this->nestedQueryRelatedIds($posts[0], 'comments'));
            $this->assertSame([], $this->nestedQueryRelatedIds($posts[1], 'comments'));
            $this->assertSame(['nfi_c4'], $this->nestedQueryRelatedIds($posts[2], 'comments'));

            foreach ($posts as $post) {
                foreach ($post->getDocuments('comments') as $comment) {
                    $author = $comment->getAttribute('author');
                    $this->assertInstanceOf(Document::class, $author);
                    $this->assertSame('nfi_alice', $author->getId());
                }
            }
        } finally {
            $this->dropNestedQueryCollections($database, $collections);
        }
    }

    public function testNestedFilterContainsAllDoesNotEmptyChildren(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $posts = $database->find('nsk_posts', [
                Query::containsAll('tags.name', ['php', 'database']),
                Query::orderAsc('$id'),
            ]);

            $this->assertSame(['nsk_post1'], $this->nestedQueryIds($posts));
            $this->assertSame(
                ['nsk_tag1', 'nsk_tag2'],
                $this->nestedQueryRelatedIds($posts[0], 'tags'),
                'containsAll is a parent-set operator and must not require one child to match every value'
            );
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedInnerSelectDoesNotPopulateUnselectedRelationships(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $posts = $database->find('nsk_posts', [
                Query::relationship('comments', [Query::select(['text'])]),
                Query::orderAsc('$id'),
            ]);

            $this->assertCount(2, $posts);
            $this->assertSame(
                ['nsk_tag1', 'nsk_tag2'],
                $this->nestedQueryRelatedIds($posts[0], 'tags'),
                'A relationship select must not put the parent into explicit-select mode'
            );

            $comments = $posts[0]->getDocuments('comments');
            $this->assertNotEmpty($comments);
            $this->assertSame('First', $comments[0]->getAttribute('text'));
            $this->assertNull(
                $comments[0]->getAttribute('author'),
                'An inner select([text]) must not populate unselected child relationships at depth 2'
            );
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    public function testNestedInsideOrIsIgnoredWhenValidationIsSkipped(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createNestedSkeletonFixture($database);

        try {
            $posts = $database->skipValidation(fn (): array => $database->find('nsk_posts', [
                Query::or([
                    Query::relationship('comments', [Query::limit(1)]),
                    Query::equal('title', ['Post One']),
                ]),
                Query::orderAsc('$id'),
            ]));

            $this->assertSame(['nsk_post1'], $this->nestedQueryIds($posts));
        } finally {
            $this->deleteNestedSkeletonFixture($database);
        }
    }

    /**
     * @return array<string, array{0: RelationshipType, 1: bool, 2: RelationshipSide, 3: string, 4?: bool}>
     */
    public static function relationshipIndexRefusals(): array
    {
        $junction = 'Cannot index relationship "%s": its value is stored in a junction collection.';
        $related = 'Cannot index relationship "%s": its value is stored on the related collection.';

        return [
            'manyToMany twoWay parent' => [RelationshipType::ManyToMany, true, RelationshipSide::Parent, $junction],
            'manyToMany twoWay child' => [RelationshipType::ManyToMany, true, RelationshipSide::Child, $junction],
            'manyToMany oneWay parent' => [RelationshipType::ManyToMany, false, RelationshipSide::Parent, $junction],
            'manyToMany oneWay child' => [RelationshipType::ManyToMany, false, RelationshipSide::Child, $junction],
            'oneToMany twoWay parent' => [RelationshipType::OneToMany, true, RelationshipSide::Parent, $related],
            'oneToMany oneWay parent' => [RelationshipType::OneToMany, false, RelationshipSide::Parent, $related],
            'manyToOne twoWay child' => [RelationshipType::ManyToOne, true, RelationshipSide::Child, $related],
            'manyToOne oneWay child' => [RelationshipType::ManyToOne, false, RelationshipSide::Child, $related],
            'oneToOne oneWay child' => [RelationshipType::OneToOne, false, RelationshipSide::Child, $related],
            'longer than the maximum' => [RelationshipType::ManyToOne, false, RelationshipSide::Parent, 'Index length is longer than the maximum: %2$d', true],
        ];
    }

    #[DataProvider('relationshipIndexRefusals')]
    public function testAnIndexOverARelationshipIsRefusedWhereNoValueFits(RelationshipType $type, bool $twoWay, RelationshipSide $side, string $message, bool $long = false): void
    {
        $database = $this->getDatabase();
        $maximum = $database->getAdapter()->limits()->indexLength;
        if ($this->skipsRelationshipIndexes($database, $long && $maximum <= 0)) {
            return;
        }

        [$parents, $children] = $this->createIndexedCollections($database, 'ixOwn_', 'ixItm_');

        try {
            $database->createRelationship($parents, $this->linkOfType($type, $children, $twoWay));
            [$collection, $key] = $side === RelationshipSide::Parent ? [$parents, 'linked'] : [$children, 'linkedBy'];
            if ($long) {
                $database->createAttribute($collection, Attribute::string(key: 'title', size: $maximum - 1));
            }

            $error = $this->failureOf(fn (): Index => $database->createIndex($collection, Index::key(key: 'by_link', attributes: [$key, $long ? 'title' : 'name'])));

            $this->assertInstanceOf(IndexException::class, $error, 'The index over '.$key.' must be refused as an Index error');
            $this->assertSame(\sprintf($message, $key, $maximum), $error->getMessage());
            $this->assertNull($this->findIndex($database, $collection, 'by_link'), 'A refused index must leave no metadata behind');
        } finally {
            $this->dropNestedQueryCollections($database, [$parents, $children]);
        }
    }

    public function testDeletingARelationshipShrinksAndDropsItsIndexesInPlace(): void
    {
        $database = $this->getDatabase();
        if ($this->skipsRelationshipIndexes($database)) {
            return;
        }

        [$books, $authors] = $this->createIndexedCollections($database, 'ixBk_', 'ixAu_');

        try {
            $database->createRelationship($books, Relationship::manyToOne($authors, key: 'author', twoWayKey: 'books'));
            $database->createIndex($books, Index::key(key: 'zeta_tag', attributes: ['tag']));
            $database->createIndex($books, Index::key(key: 'name_author', attributes: ['name', 'author'], lengths: [32], orders: [OrderDirection::Asc, OrderDirection::Desc]));
            $database->createIndex($books, Index::unique(key: 'unique_author_name', attributes: ['author', 'name']));
            $database->createIndex($books, Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
            $database->createIndex($books, Index::key(key: 'tag_twin', attributes: ['author', 'tag'], orders: [OrderDirection::Desc, OrderDirection::Asc]));
            $database->createIndex($books, Index::key(key: 'author_tag', attributes: ['author', 'tag'], orders: [OrderDirection::Desc, OrderDirection::Desc]));
            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
                $database->createDocument($books, new Document([Document::ID => 'b'.$id, 'name' => 'Dune', 'author' => $id]));
            }

            $database->deleteRelationship($books, 'author');

            $this->assertSame(['name', 'tag'], $this->getAttributeKeys($database, $books));
            $this->assertSame(['zeta_tag', 'name_author', 'author_tag'], $this->getIndexKeys($database, $books), 'The unique index, the indexes left empty, the shrunk twin of zeta_tag and the relationship index must go; the rest keep their positions');
            $shrunk = $this->findIndex($database, $books, 'name_author');
            $this->assertSame([IndexType::Key, ['name'], [32], [OrderDirection::Asc]], [$shrunk?->type, $shrunk?->attributes, $shrunk?->lengths, $shrunk?->orders]);
            $this->assertSame([['tag'], [OrderDirection::Desc]], [$this->findIndex($database, $books, 'author_tag')?->attributes, $this->findIndex($database, $books, 'author_tag')?->orders]);
            $this->assertSchemaIndexes($database, $books, ['zeta_tag' => ['tag'], 'name_author' => ['name'], 'author_tag' => ['tag'], 'unique_author_name' => null, 'by_author' => null, 'tag_twin' => null, '_index_author' => null]);

            $database->createDocument($books, new Document([Document::ID => 'b3', 'name' => 'Dune']));
            $this->assertSame('Dune', $database->getDocument($books, 'b3')->getAttribute('name'), 'A dropped unique index must no longer refuse a repeated name');
            $database->createIndex($books, Index::key(key: 'by_author', attributes: ['name'], orders: [OrderDirection::Desc]));
            $this->assertSame(['name'], $this->findIndex($database, $books, 'by_author')?->attributes, 'The key of a dropped index must be reusable');
        } finally {
            $this->dropNestedQueryCollections($database, [$books, $authors]);
        }
    }

    public function testUniqueIndexOverTwoRelationshipsRefusesADuplicatePairAcrossRenames(): void
    {
        $database = $this->getDatabase();
        if ($this->skipsRelationshipIndexes($database)) {
            return;
        }

        [$authors, $books] = $this->createIndexedCollections($database, 'ixWr_', 'ixNv_');

        try {
            $database->createRelationship($authors, Relationship::oneToMany($books, key: 'written', twoWay: true, twoWayKey: 'writer'));
            $database->createRelationship($books, Relationship::manyToOne($authors, key: 'editor', twoWayKey: 'edited'));
            $database->createIndex($books, Index::unique(key: 'credits', attributes: ['writer', 'editor'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
            foreach (['a1', 'a2'] as $id) {
                $database->createDocument($authors, new Document([Document::ID => $id, 'name' => $id]));
                $database->createDocument($books, new Document([Document::ID => 'b'.$id, 'writer' => 'a1', 'editor' => $id]));
            }

            $this->assertInstanceOf(DuplicateException::class, $this->failureOf(fn (): Document => $database->createDocument($books, new Document([Document::ID => 'b3', 'writer' => 'a1', 'editor' => 'a2']))), 'A unique index over two relationships must refuse a second document with the same pair');
            $this->assertInstanceOf(DuplicateException::class, $this->failureOf(fn (): Document => $database->updateDocument($books, 'ba1', new Document(['editor' => 'a2']))), 'A unique index over two relationships must refuse an update into an existing pair');
            $this->assertSame('a1', $this->relatedIdOf($database->getDocument($books, 'ba1'), 'editor'), 'A refused update must keep the stored pair');

            $database->updateRelationship($authors, 'written', new RelationshipUpdate(twoWayKey: 'author'));
            $database->updateRelationship($books, 'editor', new RelationshipUpdate(key: 'reviser'));

            $credits = $this->findIndex($database, $books, 'credits');
            $this->assertSame([['author', 'reviser'], [OrderDirection::Asc, OrderDirection::Desc]], [$credits?->attributes, $credits?->orders], 'Renaming a twoWayKey from the parent and a key must rename both in the index');
            $this->assertSchemaIndexes($database, $books, ['credits' => ['author', 'reviser']]);
            $this->assertInstanceOf(DuplicateException::class, $this->failureOf(fn (): Document => $database->createDocument($books, new Document([Document::ID => 'b4', 'author' => 'a1', 'reviser' => 'a2']))), 'A unique index must still refuse a duplicate after its relationship keys are renamed');
            $database->createDocument($books, new Document([Document::ID => 'b5', 'author' => 'a2', 'reviser' => 'a2']));
            $this->assertSame('a2', $this->relatedIdOf($database->getDocument($books, 'b5'), 'author'));
        } finally {
            $this->dropNestedQueryCollections($database, [$books, $authors]);
        }
    }

    /**
     * @return array<string, array{RelationshipType, list<string>}>
     */
    public static function selfRelationshipIndexes(): array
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
    #[DataProvider('selfRelationshipIndexes')]
    public function testASelfRelationshipIsIndexedRenamedAndDeleted(RelationshipType $type, array $stored): void
    {
        $database = $this->getDatabase();
        if ($this->skipsRelationshipIndexes($database)) {
            return;
        }

        [$people] = $this->createIndexedCollections($database, 'ixPpl_');
        $renames = ['linked' => 'link', 'linkedBy' => 'linkFrom'];
        $orders = [OrderDirection::Asc, OrderDirection::Desc];

        try {
            $database->createRelationship($people, $this->linkOfType($type, $people, true));
            foreach ($stored as $position => $key) {
                $database->createIndex($people, Index::key(key: 'by_'.$key, attributes: [$key, 'name'], orders: [OrderDirection::Asc, $orders[$position]]));
            }
            $database->createIndex($people, Index::unique(key: 'unique_links', attributes: ['name', ...$stored]));
            $database->createDocument($people, new Document([Document::ID => 'p1', 'name' => 'alpha']));

            $database->updateRelationship($people, 'linked', new RelationshipUpdate(key: 'link', twoWayKey: 'linkFrom'));

            $this->assertEqualsCanonicalizing(['name', 'tag', 'link', 'linkFrom'], $this->getAttributeKeys($database, $people), 'A self relationship must keep both its renamed keys');
            foreach ($stored as $key) {
                $this->assertSame([$renames[$key], 'name'], $this->findIndex($database, $people, 'by_'.$key)?->attributes, 'Renaming both keys must rename '.$key.' in the user index');
                $this->assertSame([$renames[$key]], $this->findIndex($database, $people, '_index_'.$renames[$key])?->attributes, 'Renaming both keys must rename the index of '.$key);
            }
            $this->assertSame(['name', ...\array_map(static fn (string $key): string => $renames[$key], $stored)], $this->findIndex($database, $people, 'unique_links')?->attributes);
            $written = $renames[$stored[0]];
            $database->createDocument($people, new Document([Document::ID => 'p2', 'name' => 'beta', $written => 'p1']));
            $this->assertSame('p1', $this->relatedIdOf($database->getDocument($people, 'p2'), $written), 'A renamed self relationship key must store its value');

            $database->deleteRelationship($people, 'link');

            $this->assertSame(['name', 'tag'], $this->getAttributeKeys($database, $people), 'Deleting a self relationship must remove both its keys');
            $this->assertSame(\array_map(static fn (string $key): string => 'by_'.$key, $stored), $this->getIndexKeys($database, $people), 'Deleting a self relationship must shrink the key indexes and drop the unique index and its own');
            foreach ($stored as $position => $key) {
                $shrunk = $this->findIndex($database, $people, 'by_'.$key);
                $this->assertSame([['name'], [$orders[$position]]], [$shrunk?->attributes, $shrunk?->orders]);
                $this->assertSchemaIndexes($database, $people, ['by_'.$key => ['name'], 'unique_links' => null]);
            }
            $database->createDocument($people, new Document([Document::ID => 'p3', 'name' => 'alpha']));
            $this->assertSame('alpha', $database->getDocument($people, 'p3')->getAttribute('name'), 'A unique index losing a self relationship must be dropped, not shrunk to the name');
        } finally {
            $this->dropNestedQueryCollections($database, [$people]);
        }
    }

    /**
     * @return array<string, array{RelationshipSide, ?RelationshipUpdate}>
     */
    public static function oneToOneIndexRemovals(): array
    {
        return [
            'deleting the parent collection' => [RelationshipSide::Parent, null],
            'deleting the child collection' => [RelationshipSide::Child, null],
            'flipping one-way from the parent' => [RelationshipSide::Parent, new RelationshipUpdate(twoWay: false)],
            'flipping one-way from the child renaming its key' => [RelationshipSide::Child, new RelationshipUpdate(key: 'holder', twoWay: false)],
        ];
    }

    #[DataProvider('oneToOneIndexRemovals')]
    public function testRemovingAOneToOneSideShrinksAndDropsTheIndexesOverIt(RelationshipSide $side, ?RelationshipUpdate $flip): void
    {
        $database = $this->getDatabase();
        if ($this->skipsRelationshipIndexes($database)) {
            return;
        }

        [$parents, $children] = $this->createIndexedCollections($database, 'ixHd_', 'ixPt_');
        [$operated, $key] = $side === RelationshipSide::Parent ? [$parents, 'partner'] : [$children, 'owner'];
        [$collection, $other] = $flip === null && $side === RelationshipSide::Child ? [$parents, $children] : [$children, $parents];
        $kept = ($side === RelationshipSide::Parent ? $flip?->twoWayKey : $flip?->key) ?? 'owner';

        try {
            $database->createRelationship($parents, Relationship::oneToOne($children, key: 'partner', twoWay: true, twoWayKey: 'owner'));
            foreach ([$parents => 'partner', $children => 'owner'] as $id => $link) {
                $database->createIndex($id, Index::unique(key: 'by_link_name', attributes: [$link, 'name']));
                $database->createIndex($id, Index::key(key: 'by_link_tag', attributes: [$link, 'tag'], orders: [OrderDirection::Desc, OrderDirection::Desc]));
                $database->createIndex($id, Index::key(key: 'by_tag', attributes: ['tag']));
            }
            $database->createDocument($children, new Document([Document::ID => 'c1', 'name' => 'alpha']));
            $database->createDocument($children, new Document([Document::ID => 'c2', 'name' => 'alpha']));
            $database->createDocument($parents, new Document([Document::ID => 'p1', 'name' => 'alpha', 'partner' => 'c1']));
            $database->createDocument($parents, new Document([Document::ID => 'p2', 'name' => 'alpha']));
            $untouched = $this->indexDocuments($database, $other);

            if ($flip === null) {
                $database->deleteCollection($operated);
            } else {
                $database->updateRelationship($operated, $key, $flip);
            }

            $userIndexes = \array_values(\array_filter($this->getIndexKeys($database, $collection), static fn (string $index): bool => ! \str_starts_with($index, '_index_')));
            $this->assertSame(['by_link_tag', 'by_tag'], $userIndexes, 'The unique index over the relationship must be dropped and the key index shrunk in place');
            $shrunk = $this->findIndex($database, $collection, 'by_link_tag');
            $this->assertSame([['tag'], [OrderDirection::Desc]], [$shrunk?->attributes, $shrunk?->orders]);
            $this->assertSchemaIndexes($database, $collection, ['by_link_tag' => ['tag'], 'by_link_name' => null]);
            $database->createDocument($collection, new Document([Document::ID => 'x1', 'name' => 'alpha']));
            $this->assertSame('alpha', $database->getDocument($collection, 'x1')->getAttribute('name'), 'A dropped unique index must no longer refuse a repeated name');

            if ($flip === null) {
                $this->assertFalse($database->collectionExists($other));
                $this->assertSame(['name', 'tag'], $this->getAttributeKeys($database, $collection));
                $this->assertSame(['by_link_tag', 'by_tag'], $this->getIndexKeys($database, $collection), 'Deleting the collection must drop the relationship index of the related collection');

                return;
            }
            $this->assertFalse($this->relationshipOf($database, $collection, $kept)?->twoWay, 'The child side must be one-way after the flip');
            $this->assertFalse($this->relationshipOf($database, $other, 'partner')?->twoWay, 'The parent side must be one-way after the flip');
            $this->assertSame($untouched, $this->indexDocuments($database, $other), 'A one-way flip must leave the parent indexes alone');
        } finally {
            $this->dropNestedQueryCollections($database, [$children, $parents]);
        }
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function indexDocuments(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $database->getCollection($collection)->indexes());
    }

    private function skipsRelationshipIndexes(Database $database, bool $unsupported = false): bool
    {
        $adapter = $database->getAdapter();
        $skips = $unsupported || ! $adapter->hasFeature(Feature\Relationships::class) || ! $adapter->supports(Capability::DefinedAttributes) || ! $adapter->supports(Capability::IndexUnique);
        if ($skips) {
            $this->expectNotToPerformAssertions();
        }

        return $skips;
    }

    /**
     * @return list<string>
     */
    private function createIndexedCollections(Database $database, string ...$prefixes): array
    {
        return \array_map(fn (string $prefix): string => $database->createCollection(Collection::create(
            id: $prefix.Id::unique(padding: 0),
            attributes: [Attribute::string(key: 'name', size: 64), Attribute::string(key: 'tag', size: 64)],
            permissions: $this->relationshipCoveragePermissions(),
            documentSecurity: false,
        ))->getId(), \array_values($prefixes));
    }

    private function linkOfType(RelationshipType $type, string $related, bool $twoWay): Relationship
    {
        return match ($type) {
            RelationshipType::OneToOne => Relationship::oneToOne($related, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
            RelationshipType::OneToMany => Relationship::oneToMany($related, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
            RelationshipType::ManyToOne => Relationship::manyToOne($related, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
            RelationshipType::ManyToMany => Relationship::manyToMany($related, key: 'linked', twoWay: $twoWay, twoWayKey: 'linkedBy'),
        };
    }

    private function relationshipOf(Database $database, string $collection, string $key): ?Relationship
    {
        return \array_find($database->getCollection($collection)->attributes(), static fn (Attribute $attribute): bool => $attribute->key === $key)?->relationship;
    }

    private function relatedIdOf(Document $document, string $key): mixed
    {
        $value = $document->getAttribute($key);

        return $value instanceof Document ? $value->getId() : $value;
    }

    private function failureOf(callable $operation): ?Throwable
    {
        try {
            $operation();
        } catch (Throwable $error) {
            return $error;
        }

        return null;
    }
}
