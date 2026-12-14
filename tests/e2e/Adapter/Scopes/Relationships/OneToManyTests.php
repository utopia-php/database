<?php

namespace Tests\E2E\Adapter\Scopes\Relationships;

use Exception;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Restricted as RestrictedException;
use Utopia\Database\Exception\Structure;
use Utopia\Database\Id;
use Utopia\Database\Operator;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipDeleteAction;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Query\Schema\ColumnType;

trait OneToManyTests
{
    public function testLinkingAChildThroughItsParentKeepsItsUpdatedAtUnderPreservedDates(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $stored = '2020-01-01T00:00:00.000+00:00';
        $any = [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any())];
        $database->createCollection(Collection::create(id: 'dated_authors', permissions: $any, documentSecurity: false));
        $database->createCollection(Collection::create(id: 'dated_books', permissions: $any, documentSecurity: false));
        $database->createAttribute('dated_authors', Attribute::string(key: 'name', size: 64));
        $database->createAttribute('dated_books', Attribute::string(key: 'name', size: 64));
        $database->createRelationship('dated_authors', Relationship::oneToMany('dated_books', key: 'books', twoWay: true, twoWayKey: 'author', onDelete: RelationshipDeleteAction::SetNull));

        try {
            $database->withPreserveDates(true, function () use ($database, $stored): void {
                $database->createDocument('dated_authors', new Document(['$id' => 'author3', 'name' => 'Linus', '$createdAt' => $stored, '$updatedAt' => $stored]));
                foreach (['book4', 'book5'] as $id) {
                    $database->createDocument('dated_books', new Document(['$id' => $id, 'name' => $id, '$createdAt' => $stored, '$updatedAt' => $stored]));
                }
                $database->updateDocument('dated_authors', 'author3', new Document(['books' => ['book4', 'book5']]));
            });

            foreach (['book4', 'book5'] as $id) {
                $book = $database->getDocument('dated_books', $id);
                $author = $book->getAttribute('author');
                $this->assertInstanceOf(Document::class, $author, $id);
                $this->assertSame('author3', $author->getId(), $id);
                $this->assertSame($stored, $book->getUpdatedAt(), $id);
            }
        } finally {
            $database->deleteCollection('dated_authors');
            $database->deleteCollection('dated_books');
        }
    }

    public function testOneToManyOneWayRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'artist'));
        $database->createCollection(Collection::create(id: 'album'));

        $database->createAttribute('artist', Attribute::string(key: 'name', required: true));
        $database->createAttribute('album', Attribute::string(key: 'name', required: true));
        $database->createAttribute('album', Attribute::double(key: 'price', required: true));

        $database->createRelationship('artist', Relationship::oneToMany(relatedCollection: 'album', key: 'albums'));

        // Check metadata for collection
        $collection = $database->getCollection('artist');
        foreach ($collection->attributes() as $attribute) {
            if ($attribute->key === 'albums') {
                $this->assertEquals(ColumnType::Relationship, $attribute->type);
                $this->assertEquals('albums', $attribute->key);
                $relationship = $attribute->relationship;
                $this->assertNotNull($relationship);
                $this->assertSame('album', $relationship->relatedCollection);
                $this->assertSame(RelationshipType::OneToMany, $relationship->type);
                $this->assertSame(false, $relationship->twoWay);
                $this->assertSame('artist', $relationship->twoWayKey);
            }
        }

        // Create document with relationship with nested data
        $artist1 = $database->createDocument('artist', new Document([
            '$id' => 'artist1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Artist 1',
            'albums' => [
                [
                    '$id' => 'album1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Album 1',
                    'price' => 9.99,
                ],
            ],
        ]));

        // Update a document with non existing related document. It should not get added to the list.
        $database->updateDocument('artist', 'artist1', $artist1->setAttribute('albums', ['album1', 'no-album']));

        $artist1Document = $database->getDocument('artist', 'artist1');
        // Assert document does not contain non existing relation document.
        $this->assertEquals(1, \count($artist1Document->getDocuments('albums')));

        // Create document with relationship with related ID
        $database->createDocument('album', new Document([
            '$id' => 'album2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Album 2',
            'price' => 19.99,
        ]));
        $database->createDocument('artist', new Document([
            '$id' => 'artist2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Artist 2',
            'albums' => [
                'album2',
                [
                    '$id' => 'album33',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Album 3',
                    'price' => 33.33,
                ],
            ],
        ]));

        $documents = $database->find('artist', [
            Query::select(['name']),
            Query::limit(1),
        ]);
        $this->assertArrayNotHasKey('albums', $documents[0]);

        // Get document with relationship
        $artist = $database->getDocument('artist', 'artist1');
        $albums = $artist->getDocuments('albums');
        $this->assertEquals('album1', $albums[0]->getId());
        $this->assertArrayNotHasKey('artist', $albums[0]);

        $artist = $database->getDocument('artist', 'artist2');
        $albums = $artist->getDocuments('albums');
        $this->assertEquals('album2', $albums[0]->getId());
        $this->assertArrayNotHasKey('artist', $albums[0]);
        $this->assertEquals('album33', $albums[1]->getId());
        $this->assertCount(2, $albums);

        // Get related document
        $album = $database->getDocument('album', 'album1');
        $this->assertArrayNotHasKey('artist', $album);

        $album = $database->getDocument('album', 'album2');
        $this->assertArrayNotHasKey('artist', $album);

        $artists = $database->find('artist');

        $this->assertEquals(2, \count($artists));

        // Select related document attributes
        $artist = $database->findOne('artist', [
            Query::select(['*', 'albums.name']),
        ]);

        if ($artist->isEmpty()) {
            $this->fail('Artist not found');
        }

        $this->assertEquals('Album 1', $artist->getDocuments('albums')[0]->getAttribute('name'));
        $this->assertArrayNotHasKey('price', $artist->getDocuments('albums')[0]);

        $artist = $database->getDocument('artist', 'artist1', [
            Query::select(['*', 'albums.name']),
        ]);

        $this->assertEquals('Album 1', $artist->getDocuments('albums')[0]->getAttribute('name'));
        $this->assertArrayNotHasKey('price', $artist->getDocuments('albums')[0]);

        // Update root document attribute without altering relationship
        $artist1 = $database->updateDocument(
            'artist',
            $artist1->getId(),
            $artist1->setAttribute('name', 'Artist 1 Updated')
        );

        $this->assertEquals('Artist 1 Updated', $artist1->getAttribute('name'));
        $artist1 = $database->getDocument('artist', 'artist1');
        $this->assertEquals('Artist 1 Updated', $artist1->getAttribute('name'));

        // Update nested document attribute
        $albums = $artist1->getDocuments('albums');
        $albums[0]->setAttribute('name', 'Album 1 Updated');

        $artist1 = $database->updateDocument(
            'artist',
            $artist1->getId(),
            $artist1->setAttribute('albums', $albums)
        );

        $this->assertEquals('Album 1 Updated', $artist1->getDocuments('albums')[0]->getAttribute('name'));
        $artist1 = $database->getDocument('artist', 'artist1');
        $this->assertEquals('Album 1 Updated', $artist1->getDocuments('albums')[0]->getAttribute('name'));

        $albumId = $artist1->getDocuments('albums')[0]->getId();
        $albumDocument = $database->getDocument('album', $albumId);
        $albumDocument->setAttribute('name', 'Album 1 Updated!!!');
        $database->updateDocument('album', $albumDocument->getId(), $albumDocument);
        $albumDocument = $database->getDocument('album', $albumDocument->getId());
        $artist1 = $database->getDocument('artist', $artist1->getId());

        $this->assertEquals('Album 1 Updated!!!', $albumDocument->getAttribute('name'));
        $this->assertEquals($albumDocument->getId(), $artist1->getDocuments('albums')[0]->getId());
        $this->assertEquals($albumDocument->getAttribute('name'), $artist1->getDocuments('albums')[0]->getAttribute('name'));

        // Create new document with no relationship
        $artist3 = $database->createDocument('artist', new Document([
            '$id' => 'artist3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Artist 3',
        ]));

        // Update to relate to created document
        $artist3 = $database->updateDocument(
            'artist',
            $artist3->getId(),
            $artist3->setAttribute('albums', [new Document([
                '$id' => 'album3',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Album 3',
                'price' => 29.99,
            ])])
        );

        $this->assertEquals('Album 3', $artist3->getDocuments('albums')[0]->getAttribute('name'));
        $artist3 = $database->getDocument('artist', 'artist3');
        $this->assertEquals('Album 3', $artist3->getDocuments('albums')[0]->getAttribute('name'));

        // Update document with new related documents, will remove existing relations
        $database->updateDocument(
            'artist',
            $artist1->getId(),
            $artist1->setAttribute('albums', ['album2'])
        );

        // Update document with new related documents, will remove existing relations
        $database->updateDocument(
            'artist',
            $artist1->getId(),
            $artist1->setAttribute('albums', ['album1', 'album2'])
        );

        // Rename relationship key
        $database->updateRelationship(
            'artist',
            'albums',
            new Update(key: 'newAlbums')
        );

        // Get document with new relationship key
        $artist = $database->getDocument('artist', 'artist1');
        $albums = $artist->getDocuments('newAlbums');
        $this->assertEquals('album1', $albums[0]->getId());

        // Create new document with no relationship
        $database->createDocument('artist', new Document([
            '$id' => 'artist4',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Artist 4',
        ]));

        // Can delete document with no relationship when on delete is set to restrict
        $deleted = $database->deleteDocument('artist', 'artist4');
        $this->assertEquals(true, $deleted);

        $artist4 = $database->getDocument('artist', 'artist4');
        $this->assertEquals(true, $artist4->isEmpty());

        // Try to delete document while still related to another with on delete: restrict
        try {
            $database->deleteDocument('artist', 'artist1');
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Cannot delete document because it has at least one related document.', $e->getMessage());
        }

        // Change on delete to set null
        $database->updateRelationship(
            collection: 'artist',
            key: 'newAlbums',
            update: new Update(onDelete: RelationshipDeleteAction::SetNull)
        );

        // Delete parent, set child relationship to null
        $database->deleteDocument('artist', 'artist1');

        // Check relation was set to null
        $album2 = $database->getDocument('album', 'album2');
        $this->assertEquals(null, $album2->getAttribute('artist', ''));

        // Relate again
        $database->updateDocument(
            'album',
            $album2->getId(),
            $album2->setAttribute('artist', 'artist2')
        );

        // Change on delete to cascade
        $database->updateRelationship(
            collection: 'artist',
            key: 'newAlbums',
            update: new Update(onDelete: RelationshipDeleteAction::Cascade)
        );

        // Delete parent, will delete child
        $database->deleteDocument('artist', 'artist2');

        // Check parent and child were deleted
        $library = $database->getDocument('artist', 'artist2');
        $this->assertEquals(true, $library->isEmpty());

        $library = $database->getDocument('album', 'album2');
        $this->assertEquals(true, $library->isEmpty());

        $albums = [];
        for ($i = 1; $i <= 50; $i++) {
            $albums[] = [
                '$id' => 'album_'.$i,
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'album '.$i.' '.'Artist 100',
                'price' => 100,
            ];
        }

        $artist = $database->createDocument('artist', new Document([
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Artist 100',
            'newAlbums' => $albums,
        ]));

        $artist = $database->getDocument('artist', $artist->getId());
        $this->assertCount(50, $artist->getDocuments('newAlbums'));

        $albums = $database->find('album', [
            Query::equal('artist', [$artist->getId()]),
            Query::limit(999),
        ]);

        $this->assertCount(50, $albums);

        $count = $database->count('album', [
            Query::equal('artist', [$artist->getId()]),
        ]);

        $this->assertEquals(50, $count);

        $database->deleteDocument('album', 'album_1');
        $artist = $database->getDocument('artist', $artist->getId());
        $this->assertCount(49, $artist->getDocuments('newAlbums'));

        $database->deleteDocument('artist', $artist->getId());

        $albums = $database->find('album', [
            Query::equal('artist', [$artist->getId()]),
            Query::limit(999),
        ]);

        $this->assertCount(0, $albums);

        // Delete relationship
        $database->deleteRelationship(
            'artist',
            'newAlbums'
        );

        // Try to get document again
        $artist = $database->getDocument('artist', 'artist1');
        $albums = $artist->getAttribute('newAlbums', '');
        $this->assertEquals(null, $albums);
    }

    public function testOneToManyTwoWayRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'customer'));
        $database->createCollection(Collection::create(id: 'account'));

        $database->createAttribute('customer', Attribute::string(key: 'name', required: true));
        $database->createAttribute('account', Attribute::string(key: 'name', required: true));
        $database->createAttribute('account', Attribute::string(key: 'number', required: true));

        $database->createRelationship('customer', Relationship::oneToMany(relatedCollection: 'account', twoWay: true, key: 'accounts'));

        // Check metadata for collection
        $collection = $database->getCollection('customer');
        foreach ($collection->attributes() as $attribute) {
            if ($attribute->key === 'accounts') {
                $this->assertEquals(ColumnType::Relationship, $attribute->type);
                $this->assertEquals('accounts', $attribute->key);
                $relationship = $attribute->relationship;
                $this->assertNotNull($relationship);
                $this->assertSame('account', $relationship->relatedCollection);
                $this->assertSame(RelationshipType::OneToMany, $relationship->type);
                $this->assertSame(true, $relationship->twoWay);
                $this->assertSame('customer', $relationship->twoWayKey);
            }
        }

        // Check metadata for related collection
        $collection = $database->getCollection('account');
        foreach ($collection->attributes() as $attribute) {
            if ($attribute->key === 'customer') {
                $this->assertEquals(ColumnType::Relationship, $attribute->type);
                $this->assertEquals('customer', $attribute->key);
                $relationship = $attribute->relationship;
                $this->assertNotNull($relationship);
                $this->assertSame('customer', $relationship->relatedCollection);
                $this->assertSame(RelationshipType::OneToMany, $relationship->type);
                $this->assertSame(true, $relationship->twoWay);
                $this->assertSame('accounts', $relationship->twoWayKey);
            }
        }

        // Create document with relationship with nested data
        $customer1 = $database->createDocument('customer', new Document([
            '$id' => 'customer1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Customer 1',
            'accounts' => [
                [
                    '$id' => 'account1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Account 1',
                    'number' => '123456789',
                ],
            ],
        ]));

        // Update a document with non existing related document. It should not get added to the list.
        $database->updateDocument('customer', 'customer1', $customer1->setAttribute('accounts', ['account1', 'no-account']));

        $customer1Document = $database->getDocument('customer', 'customer1');
        // Assert document does not contain non existing relation document.
        $this->assertEquals(1, \count($customer1Document->getDocuments('accounts')));

        // Create document with relationship with related ID
        $account2 = $database->createDocument('account', new Document([
            '$id' => 'account2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Account 2',
            'number' => '987654321',
        ]));
        $database->createDocument('customer', new Document([
            '$id' => 'customer2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Customer 2',
            'accounts' => [
                'account2',
            ],
        ]));

        // Create from child side
        $database->createDocument('account', new Document([
            '$id' => 'account3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Account 3',
            'number' => '123456789',
            'customer' => [
                '$id' => 'customer3',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Customer 3',
            ],
        ]));
        $database->createDocument('customer', new Document([
            '$id' => 'customer4',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Customer 4',
        ]));
        $database->createDocument('account', new Document([
            '$id' => 'account4',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Account 4',
            'number' => '123456789',
            'customer' => 'customer4',
        ]));

        // Get documents with relationship
        $customer = $database->getDocument('customer', 'customer1');
        $accounts = $customer->getDocuments('accounts');
        $this->assertEquals('account1', $accounts[0]->getId());
        $this->assertArrayNotHasKey('customer', $accounts[0]);

        $customer = $database->getDocument('customer', 'customer2');
        $accounts = $customer->getDocuments('accounts');
        $this->assertEquals('account2', $accounts[0]->getId());
        $this->assertArrayNotHasKey('customer', $accounts[0]);

        $customer = $database->getDocument('customer', 'customer3');
        $accounts = $customer->getDocuments('accounts');
        $this->assertEquals('account3', $accounts[0]->getId());
        $this->assertArrayNotHasKey('customer', $accounts[0]);

        $customer = $database->getDocument('customer', 'customer4');
        $accounts = $customer->getDocuments('accounts');
        $this->assertEquals('account4', $accounts[0]->getId());
        $this->assertArrayNotHasKey('customer', $accounts[0]);

        // Get related documents
        $account = $database->getDocument('account', 'account1');
        $customer = $account->getDocument('customer');
        $this->assertEquals('customer1', $customer->getId());
        $this->assertArrayNotHasKey('accounts', $customer);

        $account = $database->getDocument('account', 'account2');
        $customer = $account->getDocument('customer');
        $this->assertEquals('customer2', $customer->getId());
        $this->assertArrayNotHasKey('accounts', $customer);

        $account = $database->getDocument('account', 'account3');
        $customer = $account->getDocument('customer');
        $this->assertEquals('customer3', $customer->getId());
        $this->assertArrayNotHasKey('accounts', $customer);

        $account = $database->getDocument('account', 'account4');
        $customer = $account->getDocument('customer');
        $this->assertEquals('customer4', $customer->getId());
        $this->assertArrayNotHasKey('accounts', $customer);

        $customers = $database->find('customer');

        $this->assertEquals(4, \count($customers));

        // Select related document attributes
        $customer = $database->findOne('customer', [
            Query::select(['*', 'accounts.name']),
        ]);

        if ($customer->isEmpty()) {
            throw new Exception('Customer not found');
        }

        $this->assertEquals('Account 1', $customer->getDocuments('accounts')[0]->getAttribute('name'));
        $this->assertArrayNotHasKey('number', $customer->getDocuments('accounts')[0]);

        $customer = $database->getDocument('customer', 'customer1', [
            Query::select(['*', 'accounts.name']),
        ]);

        $this->assertEquals('Account 1', $customer->getDocuments('accounts')[0]->getAttribute('name'));
        $this->assertArrayNotHasKey('number', $customer->getDocuments('accounts')[0]);

        // Update root document attribute without altering relationship
        $customer1 = $database->updateDocument(
            'customer',
            $customer1->getId(),
            $customer1->setAttribute('name', 'Customer 1 Updated')
        );

        $this->assertEquals('Customer 1 Updated', $customer1->getAttribute('name'));
        $customer1 = $database->getDocument('customer', 'customer1');
        $this->assertEquals('Customer 1 Updated', $customer1->getAttribute('name'));

        $account2 = $database->getDocument('account', 'account2');

        // Update inverse root document attribute without altering relationship
        $account2 = $database->updateDocument(
            'account',
            $account2->getId(),
            $account2->setAttribute('name', 'Account 2 Updated')
        );

        $this->assertEquals('Account 2 Updated', $account2->getAttribute('name'));
        $account2 = $database->getDocument('account', 'account2');
        $this->assertEquals('Account 2 Updated', $account2->getAttribute('name'));

        // Update nested document attribute
        $accounts = $customer1->getDocuments('accounts');
        $accounts[0]->setAttribute('name', 'Account 1 Updated');

        $customer1 = $database->updateDocument(
            'customer',
            $customer1->getId(),
            $customer1->setAttribute('accounts', $accounts)
        );

        $this->assertEquals('Account 1 Updated', $customer1->getDocuments('accounts')[0]->getAttribute('name'));
        $customer1 = $database->getDocument('customer', 'customer1');
        $this->assertEquals('Account 1 Updated', $customer1->getDocuments('accounts')[0]->getAttribute('name'));

        // Update inverse nested document attribute
        $account2 = $database->updateDocument(
            'account',
            $account2->getId(),
            $account2->setAttribute(
                'customer',
                $account2
                    ->getDocument('customer')
                    ->setAttribute('name', 'Customer 2 Updated')
            )
        );

        $this->assertEquals('Customer 2 Updated', $account2->getDocument('customer')->getAttribute('name'));
        $account2 = $database->getDocument('account', 'account2');
        $this->assertEquals('Customer 2 Updated', $account2->getDocument('customer')->getAttribute('name'));

        // Create new document with no relationship
        $customer5 = $database->createDocument('customer', new Document([
            '$id' => 'customer5',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Customer 5',
        ]));

        // Update to relate to created document
        $customer5 = $database->updateDocument(
            'customer',
            $customer5->getId(),
            $customer5->setAttribute('accounts', [new Document([
                '$id' => 'account5',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Account 5',
                'number' => '123456789',
            ])])
        );

        $this->assertEquals('Account 5', $customer5->getDocuments('accounts')[0]->getAttribute('name'));
        $customer5 = $database->getDocument('customer', 'customer5');
        $this->assertEquals('Account 5', $customer5->getDocuments('accounts')[0]->getAttribute('name'));

        // Create new child document with no relationship
        $account6 = $database->createDocument('account', new Document([
            '$id' => 'account6',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Account 6',
            'number' => '123456789',
        ]));

        // Update inverse to relate to created document
        $account6 = $database->updateDocument(
            'account',
            $account6->getId(),
            $account6->setAttribute('customer', new Document([
                '$id' => 'customer6',
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                'name' => 'Customer 6',
            ]))
        );

        $this->assertEquals('Customer 6', $account6->getDocument('customer')->getAttribute('name'));
        $account6 = $database->getDocument('account', 'account6');
        $this->assertEquals('Customer 6', $account6->getDocument('customer')->getAttribute('name'));

        // Update document with new related document, will remove existing relations
        $database->updateDocument(
            'customer',
            $customer1->getId(),
            $customer1->setAttribute('accounts', ['account2'])
        );

        // Update document with new related document
        $database->updateDocument(
            'customer',
            $customer1->getId(),
            $customer1->setAttribute('accounts', ['account1', 'account2'])
        );

        // Update inverse document
        $database->updateDocument(
            'account',
            $account2->getId(),
            $account2->setAttribute('customer', 'customer2')
        );

        // Rename relationship keys on both sides
        $database->updateRelationship(
            'customer',
            'accounts',
            new Update(
                key: 'newAccounts',
                twoWayKey: 'newCustomer',
            )
        );

        // Get document with new relationship key
        $customer = $database->getDocument('customer', 'customer1');
        $accounts = $customer->getDocuments('newAccounts');
        $this->assertEquals('account1', $accounts[0]->getId());

        // Get inverse document with new relationship key
        $account = $database->getDocument('account', 'account1');
        $customer = $account->getDocument('newCustomer');
        $this->assertEquals('customer1', $customer->getId());

        // Create new document with no relationship
        $database->createDocument('customer', new Document([
            '$id' => 'customer7',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Customer 7',
        ]));

        // Can delete document with no relationship when on delete is set to restrict
        $deleted = $database->deleteDocument('customer', 'customer7');
        $this->assertEquals(true, $deleted);

        $customer7 = $database->getDocument('customer', 'customer7');
        $this->assertEquals(true, $customer7->isEmpty());

        // Try to delete document while still related to another with on delete: restrict
        try {
            $database->deleteDocument('customer', 'customer1');
            $this->fail('Failed to throw exception');
        } catch (Exception $e) {
            $this->assertEquals('Cannot delete document because it has at least one related document.', $e->getMessage());
        }

        // Change on delete to set null
        $database->updateRelationship(
            collection: 'customer',
            key: 'newAccounts',
            update: new Update(onDelete: RelationshipDeleteAction::SetNull)
        );

        // Delete parent, set child relationship to null
        $database->deleteDocument('customer', 'customer1');

        // Check relation was set to null
        $account1 = $database->getDocument('account', 'account1');
        $this->assertEquals(null, $account2->getAttribute('newCustomer', ''));

        // Relate again
        $database->updateDocument(
            'account',
            $account1->getId(),
            $account1->setAttribute('newCustomer', 'customer2')
        );

        // Change on delete to cascade
        $database->updateRelationship(
            collection: 'customer',
            key: 'newAccounts',
            update: new Update(onDelete: RelationshipDeleteAction::Cascade)
        );

        // Delete parent, will delete child
        $database->deleteDocument('customer', 'customer2');

        // Check parent and child were deleted
        $library = $database->getDocument('customer', 'customer2');
        $this->assertEquals(true, $library->isEmpty());

        $library = $database->getDocument('account', 'account2');
        $this->assertEquals(true, $library->isEmpty());

        // Delete relationship
        $database->deleteRelationship(
            'customer',
            'newAccounts'
        );

        // Try to get document again
        $customer = $database->getDocument('customer', 'customer1');
        $accounts = $customer->getAttribute('newAccounts');
        $this->assertEquals(null, $accounts);

        // Try to get inverse document again
        $accounts = $database->getDocument('account', 'account1');
        $customer = $accounts->getAttribute('newCustomer');
        $this->assertEquals(null, $customer);
    }

    public function testNestedOneToMany_OneToOneRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'countries'));
        $database->createCollection(Collection::create(id: 'cities'));
        $database->createCollection(Collection::create(id: 'mayors'));

        $database->createAttribute('cities', Attribute::string(key: 'name', required: true));
        $database->createAttribute('countries', Attribute::string(key: 'name', required: true));
        $database->createAttribute('mayors', Attribute::string(key: 'name', required: true));

        $database->createRelationship('countries', Relationship::oneToMany(relatedCollection: 'cities', twoWay: true, twoWayKey: 'country'));
        $database->createRelationship('cities', Relationship::oneToOne(
            relatedCollection: 'mayors',
            twoWay: true,
            key: 'mayor',
            twoWayKey: 'city'
        ));

        $database->createDocument('countries', new Document([
            '$id' => 'country1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Country 1',
            'cities' => [
                [
                    '$id' => 'city1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'City 1',
                    'mayor' => [
                        '$id' => 'mayor1',
                        '$permissions' => [
                            Permission::read(Role::any()),
                            Permission::update(Role::any()),
                        ],
                        'name' => 'Mayor 1',
                    ],
                ],
                [
                    '$id' => 'city2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'City 2',
                    'mayor' => [
                        '$id' => 'mayor2',
                        '$permissions' => [
                            Permission::read(Role::any()),
                        ],
                        'name' => 'Mayor 2',
                    ],
                ],
            ],
        ]));

        $documents = $database->find('countries', [
            Query::limit(1),
        ]);
        $this->assertEquals('Mayor 1', $documents[0]->getDocuments('cities')[0]->getDocument('mayor')->getAttribute('name'));

        $documents = $database->find('countries', [
            Query::select(['name']),
            Query::limit(1),
        ]);
        $this->assertArrayHasKey('name', $documents[0]);
        $this->assertArrayNotHasKey('cities', $documents[0]);

        $documents = $database->find('countries', [
            Query::select(['*']),
            Query::limit(1),
        ]);
        $this->assertArrayHasKey('name', $documents[0]);
        $this->assertArrayNotHasKey('cities', $documents[0]);

        $documents = $database->find('countries', [
            Query::select(['*', 'cities.*', 'cities.mayor.*']),
            Query::limit(1),
        ]);

        $this->assertEquals('Mayor 1', $documents[0]->getDocuments('cities')[0]->getDocument('mayor')->getAttribute('name'));

        // Insert docs to cache:
        $country1 = $database->getDocument('countries', 'country1');
        $mayor1 = $database->getDocument('mayors', 'mayor1');
        $this->assertEquals('City 1', $mayor1->getDocument('city')->getAttribute('name'));
        $this->assertEquals('City 1', $country1->getDocuments('cities')[0]->getAttribute('name'));

        $database->updateDocument('cities', 'city1', new Document([
            '$id' => 'city1',
            '$collection' => 'cities',
            'name' => 'City 1 updated',
            'mayor' => 'mayor1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));

        $mayor1 = $database->getDocument('mayors', 'mayor1');
        $country1 = $database->getDocument('countries', 'country1');

        $this->assertEquals('City 1 updated', $mayor1->getDocument('city')->getAttribute('name'));
        $this->assertEquals('City 1 updated', $country1->getDocuments('cities')[0]->getAttribute('name'));
        $this->assertEquals('city1', $country1->getDocuments('cities')[0]->getId());
        $this->assertEquals('city2', $country1->getDocuments('cities')[1]->getId());
        $this->assertEquals('mayor1', $country1->getDocuments('cities')[0]->getDocument('mayor')->getId());
        $this->assertEquals('mayor2', $country1->getDocuments('cities')[1]->getDocument('mayor')->getId());
        $this->assertArrayNotHasKey('city', $country1->getDocuments('cities')[0]->getDocument('mayor'));
        $this->assertArrayNotHasKey('city', $country1->getDocuments('cities')[1]->getDocument('mayor'));

        $database->createDocument('mayors', new Document([
            '$id' => 'mayor3',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Mayor 3',
            'city' => [
                '$id' => 'city3',
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'name' => 'City 3',
                'country' => [
                    '$id' => 'country2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Country 2',
                ],
            ],
        ]));

        $country2 = $database->getDocument('countries', 'country2');
        $this->assertEquals('city3', $country2->getDocuments('cities')[0]->getId());
        $this->assertEquals('mayor3', $country2->getDocuments('cities')[0]->getDocument('mayor')->getId());
        $this->assertArrayNotHasKey('country', $country2->getDocuments('cities')[0]);
        $this->assertArrayNotHasKey('city', $country2->getDocuments('cities')[0]->getDocument('mayor'));
    }

    public function testNestedOneToMany_OneToManyRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'dormitories'));
        $database->createCollection(Collection::create(id: 'occupants'));
        $database->createCollection(Collection::create(id: 'pets'));

        $database->createAttribute('dormitories', Attribute::string(key: 'name', required: true));
        $database->createAttribute('occupants', Attribute::string(key: 'name', required: true));
        $database->createAttribute('pets', Attribute::string(key: 'name', required: true));

        $database->createRelationship('dormitories', Relationship::oneToMany(relatedCollection: 'occupants', twoWay: true, twoWayKey: 'dormitory'));
        $database->createRelationship('occupants', Relationship::oneToMany(relatedCollection: 'pets', twoWay: true, twoWayKey: 'occupant'));

        $database->createDocument('dormitories', new Document([
            '$id' => 'dormitory1',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'House 1',
            'occupants' => [
                [
                    '$id' => 'occupant1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Occupant 1',
                    'pets' => [
                        [
                            '$id' => 'pet1',
                            '$permissions' => [
                                Permission::read(Role::any()),
                            ],
                            'name' => 'Pet 1',
                        ],
                        [
                            '$id' => 'pet2',
                            '$permissions' => [
                                Permission::read(Role::any()),
                            ],
                            'name' => 'Pet 2',
                        ],
                    ],
                ],
                [
                    '$id' => 'occupant2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Occupant 2',
                    'pets' => [
                        [
                            '$id' => 'pet3',
                            '$permissions' => [
                                Permission::read(Role::any()),
                            ],
                            'name' => 'Pet 3',
                        ],
                        [
                            '$id' => 'pet4',
                            '$permissions' => [
                                Permission::read(Role::any()),
                            ],
                            'name' => 'Pet 4',
                        ],
                    ],
                ],
            ],
        ]));

        $dormitory1 = $database->getDocument('dormitories', 'dormitory1');
        $this->assertEquals('occupant1', $dormitory1->getDocuments('occupants')[0]->getId());
        $this->assertEquals('occupant2', $dormitory1->getDocuments('occupants')[1]->getId());
        $this->assertEquals('pet1', $dormitory1->getDocuments('occupants')[0]->getDocuments('pets')[0]->getId());
        $this->assertEquals('pet2', $dormitory1->getDocuments('occupants')[0]->getDocuments('pets')[1]->getId());
        $this->assertEquals('pet3', $dormitory1->getDocuments('occupants')[1]->getDocuments('pets')[0]->getId());
        $this->assertEquals('pet4', $dormitory1->getDocuments('occupants')[1]->getDocuments('pets')[1]->getId());
        $this->assertArrayNotHasKey('dormitory', $dormitory1->getDocuments('occupants')[0]);
        $this->assertArrayNotHasKey('dormitory', $dormitory1->getDocuments('occupants')[1]);
        $this->assertArrayNotHasKey('occupant', $dormitory1->getDocuments('occupants')[0]->getDocuments('pets')[0]);
        $this->assertArrayNotHasKey('occupant', $dormitory1->getDocuments('occupants')[0]->getDocuments('pets')[1]);
        $this->assertArrayNotHasKey('occupant', $dormitory1->getDocuments('occupants')[1]->getDocuments('pets')[0]);
        $this->assertArrayNotHasKey('occupant', $dormitory1->getDocuments('occupants')[1]->getDocuments('pets')[1]);

        $database->createDocument('pets', new Document([
            '$id' => 'pet5',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Pet 5',
            'occupant' => [
                '$id' => 'occupant3',
                '$permissions' => [
                    Permission::read(Role::any()),
                ],
                'name' => 'Occupant 3',
                'dormitory' => [
                    '$id' => 'dormitory2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'House 2',
                ],
            ],
        ]));

        $pet5 = $database->getDocument('pets', 'pet5');
        $this->assertEquals('occupant3', $pet5->getDocument('occupant')->getId());
        $this->assertEquals('dormitory2', $pet5->getDocument('occupant')->getDocument('dormitory')->getId());
        $this->assertArrayNotHasKey('pets', $pet5->getDocument('occupant'));
        $this->assertArrayNotHasKey('occupant', $pet5->getDocument('occupant')->getDocument('dormitory'));
    }

    public function testNestedOneToMany_ManyToOneRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'home'));
        $database->createCollection(Collection::create(id: 'renters'));
        $database->createCollection(Collection::create(id: 'floors'));

        $database->createAttribute('home', Attribute::string(key: 'name', required: true));
        $database->createAttribute('renters', Attribute::string(key: 'name', required: true));
        $database->createAttribute('floors', Attribute::string(key: 'name', required: true));

        $database->createRelationship('home', Relationship::oneToMany(relatedCollection: 'renters', twoWay: true));
        $database->createRelationship('renters', Relationship::manyToOne(relatedCollection: 'floors', twoWay: true, key: 'floor'));

        $database->createDocument('home', new Document([
            '$id' => 'home1',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'House 1',
            'renters' => [
                [
                    '$id' => 'renter1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Occupant 1',
                    'floor' => [
                        '$id' => 'floor1',
                        '$permissions' => [
                            Permission::read(Role::any()),
                        ],
                        'name' => 'Floor 1',
                    ],
                ],
            ],
        ]));

        $home1 = $database->getDocument('home', 'home1');
        $this->assertEquals('renter1', $home1->getDocuments('renters')[0]->getId());
        $this->assertEquals('floor1', $home1->getDocuments('renters')[0]->getDocument('floor')->getId());
        $this->assertArrayNotHasKey('home', $home1->getDocuments('renters')[0]);
        $this->assertArrayNotHasKey('renters', $home1->getDocuments('renters')[0]->getDocument('floor'));

        $database->createDocument('floors', new Document([
            '$id' => 'floor2',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Floor 2',
            'renters' => [
                [
                    '$id' => 'renter2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Occupant 2',
                    'home' => [
                        '$id' => 'home2',
                        '$permissions' => [
                            Permission::read(Role::any()),
                        ],
                        'name' => 'House 2',
                    ],
                ],
            ],
        ]));

        $floor2 = $database->getDocument('floors', 'floor2');
        $this->assertEquals('renter2', $floor2->getDocuments('renters')[0]->getId());
        $this->assertArrayNotHasKey('floor', $floor2->getDocuments('renters')[0]);
        $this->assertEquals('home2', $floor2->getDocuments('renters')[0]->getDocument('home')->getId());
        $this->assertArrayNotHasKey('renter', $floor2->getDocuments('renters')[0]->getDocument('home'));
    }

    public function testNestedOneToMany_ManyToManyRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'owners'));
        $database->createCollection(Collection::create(id: 'cats'));
        $database->createCollection(Collection::create(id: 'toys'));

        $database->createAttribute('owners', Attribute::string(key: 'name', required: true));
        $database->createAttribute('cats', Attribute::string(key: 'name', required: true));
        $database->createAttribute('toys', Attribute::string(key: 'name', required: true));

        $database->createRelationship('owners', Relationship::oneToMany(relatedCollection: 'cats', twoWay: true, twoWayKey: 'owner'));
        $database->createRelationship('cats', Relationship::manyToMany(relatedCollection: 'toys', twoWay: true));

        $database->createDocument('owners', new Document([
            '$id' => 'owner1',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Owner 1',
            'cats' => [
                [
                    '$id' => 'cat1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Pet 1',
                    'toys' => [
                        [
                            '$id' => 'toy1',
                            '$permissions' => [
                                Permission::read(Role::any()),
                            ],
                            'name' => 'Toy 1',
                        ],
                    ],
                ],
            ],
        ]));

        $owner1 = $database->getDocument('owners', 'owner1');
        $this->assertEquals('cat1', $owner1->getDocuments('cats')[0]->getId());
        $this->assertArrayNotHasKey('owner', $owner1->getDocuments('cats')[0]);
        $this->assertEquals('toy1', $owner1->getDocuments('cats')[0]->getDocuments('toys')[0]->getId());
        $this->assertArrayNotHasKey('cats', $owner1->getDocuments('cats')[0]->getDocuments('toys')[0]);

        $database->createDocument('toys', new Document([
            '$id' => 'toy2',
            '$permissions' => [
                Permission::read(Role::any()),
            ],
            'name' => 'Toy 2',
            'cats' => [
                [
                    '$id' => 'cat2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                    ],
                    'name' => 'Pet 2',
                    'owner' => [
                        '$id' => 'owner2',
                        '$permissions' => [
                            Permission::read(Role::any()),
                        ],
                        'name' => 'Owner 2',
                    ],
                ],
            ],
        ]));

        $toy2 = $database->getDocument('toys', 'toy2');
        $this->assertEquals('cat2', $toy2->getDocuments('cats')[0]->getId());
        $this->assertArrayNotHasKey('toys', $toy2->getDocuments('cats')[0]);
        $this->assertEquals('owner2', $toy2->getDocuments('cats')[0]->getDocument('owner')->getId());
        $this->assertArrayNotHasKey('cats', $toy2->getDocuments('cats')[0]->getDocument('owner'));
    }

    public function testExceedMaxDepthOneToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $level1Collection = 'level1OneToMany';
        $level2Collection = 'level2OneToMany';
        $level3Collection = 'level3OneToMany';
        $level4Collection = 'level4OneToMany';

        $database->createCollection(Collection::create(id: $level1Collection));
        $database->createCollection(Collection::create(id: $level2Collection));
        $database->createCollection(Collection::create(id: $level3Collection));
        $database->createCollection(Collection::create(id: $level4Collection));

        $database->createRelationship($level1Collection, Relationship::oneToMany(relatedCollection: $level2Collection, twoWay: true));
        $database->createRelationship($level2Collection, Relationship::oneToMany(relatedCollection: $level3Collection, twoWay: true));
        $database->createRelationship($level3Collection, Relationship::oneToMany(relatedCollection: $level4Collection, twoWay: true));

        // Exceed create depth
        $level1 = $database->createDocument($level1Collection, new Document([
            '$id' => 'level1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            $level2Collection => [
                [
                    '$id' => 'level2',
                    $level3Collection => [
                        [
                            '$id' => 'level3',
                            $level4Collection => [
                                [
                                    '$id' => 'level4',
                                ],
                            ],
                        ],
                    ],
                ],
            ],
        ]));
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)));
        $this->assertEquals('level2', $level1->getDocuments($level2Collection)[0]->getId());
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)));
        $this->assertEquals('level3', $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]->getId());
        $this->assertArrayNotHasKey('level4', $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]);

        // Make sure level 4 document was not created
        $level3 = $database->getDocument($level3Collection, 'level3');
        $this->assertEquals(0, count($level3->getDocuments($level4Collection)));
        $level4 = $database->getDocument($level4Collection, 'level4');
        $this->assertTrue($level4->isEmpty());

        // Exceed fetch depth
        $level1 = $database->getDocument($level1Collection, 'level1');
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)));
        $this->assertEquals('level2', $level1->getDocuments($level2Collection)[0]->getId());
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)));
        $this->assertEquals('level3', $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]->getId());
        $this->assertArrayNotHasKey($level4Collection, $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]);

        // Exceed update depth
        $level1 = $database->updateDocument(
            $level1Collection,
            'level1',
            $level1
                ->setAttribute($level2Collection, [new Document([
                    '$id' => 'level2new',
                    $level3Collection => [
                        [
                            '$id' => 'level3new',
                            $level4Collection => [
                                [
                                    '$id' => 'level4new',
                                ],
                            ],
                        ],
                    ],
                ])])
        );
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)));
        $this->assertEquals('level2new', $level1->getDocuments($level2Collection)[0]->getId());
        $this->assertEquals(1, count($level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)));
        $this->assertEquals('level3new', $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]->getId());
        $this->assertArrayNotHasKey($level4Collection, $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]);

        // Make sure level 4 document was not created
        $level3 = $database->getDocument($level3Collection, 'level3new');
        $this->assertEquals(0, count($level3->getDocuments($level4Collection)));
        $level4 = $database->getDocument($level4Collection, 'level4new');
        $this->assertTrue($level4->isEmpty());
    }

    public function testExceedMaxDepthOneToManyChild(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $level1Collection = 'level1OneToManyChild';
        $level2Collection = 'level2OneToManyChild';
        $level3Collection = 'level3OneToManyChild';
        $level4Collection = 'level4OneToManyChild';

        $database->createCollection(Collection::create(id: $level1Collection));
        $database->createCollection(Collection::create(id: $level2Collection));
        $database->createCollection(Collection::create(id: $level3Collection));
        $database->createCollection(Collection::create(id: $level4Collection));

        $database->createRelationship($level1Collection, Relationship::oneToMany(relatedCollection: $level2Collection, twoWay: true));
        $database->createRelationship($level2Collection, Relationship::oneToMany(relatedCollection: $level3Collection, twoWay: true));
        $database->createRelationship($level3Collection, Relationship::oneToMany(relatedCollection: $level4Collection, twoWay: true));

        $level1 = $database->createDocument($level1Collection, new Document([
            '$id' => 'level1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            $level2Collection => [
                [
                    '$id' => 'level2',
                    $level3Collection => [
                        [
                            '$id' => 'level3',
                            $level4Collection => [
                                [
                                    '$id' => 'level4',
                                ],
                            ],
                        ],
                    ],
                ],
            ],
        ]));
        $this->assertArrayHasKey($level2Collection, $level1);
        $this->assertEquals('level2', $level1->getDocuments($level2Collection)[0]->getId());
        $this->assertArrayHasKey($level3Collection, $level1->getDocuments($level2Collection)[0]);
        $this->assertEquals('level3', $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]->getId());
        $this->assertArrayNotHasKey($level4Collection, $level1->getDocuments($level2Collection)[0]->getDocuments($level3Collection)[0]);

        // Confirm the 4th level document does not exist
        $level3 = $database->getDocument($level3Collection, 'level3');
        $this->assertEquals(0, count($level3->getDocuments($level4Collection)));

        // Create level 4 document
        $level3->setAttribute($level4Collection, [new Document([
            '$id' => 'level4',
        ])]);
        $level3 = $database->updateDocument($level3Collection, $level3->getId(), $level3);
        $this->assertEquals('level4', $level3->getDocuments($level4Collection)[0]->getId());

        // Verify level 4 document is set
        $level3 = $database->getDocument($level3Collection, 'level3');
        $this->assertArrayHasKey($level4Collection, $level3);
        $this->assertEquals('level4', $level3->getDocuments($level4Collection)[0]->getId());

        // Exceed fetch depth
        $level4 = $database->getDocument($level4Collection, 'level4');
        $this->assertArrayHasKey($level3Collection, $level4);
        $this->assertEquals('level3', $level4->getDocument($level3Collection)->getId());
        $this->assertArrayHasKey($level2Collection, $level4->getDocument($level3Collection));
        $this->assertEquals('level2', $level4->getDocument($level3Collection)->getDocument($level2Collection)->getId());
        $this->assertArrayNotHasKey($level1Collection, $level4->getDocument($level3Collection)->getDocument($level2Collection));
    }

    public function testOneToManyRelationshipKeyWithSymbols(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: '$symbols_coll.ection3'));
        $database->createCollection(Collection::create(id: '$symbols_coll.ection4'));

        $database->createRelationship('$symbols_coll.ection3', Relationship::oneToMany(relatedCollection: '$symbols_coll.ection4', twoWay: true));

        $doc1 = $database->createDocument('$symbols_coll.ection4', new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));
        $doc2 = $database->createDocument('$symbols_coll.ection3', new Document([
            '$id' => Id::unique(),
            'symbols_collection4' => [$doc1->getId()],
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));

        $doc1 = $database->getDocument('$symbols_coll.ection4', $doc1->getId());
        $doc2 = $database->getDocument('$symbols_coll.ection3', $doc2->getId());

        $this->assertEquals($doc2->getId(), $doc1->getDocument('symbols_collection3')->getId());
        $this->assertEquals($doc1->getId(), $doc2->getDocuments('symbols_collection4')[0]->getId());
    }

    public function testRecreateOneToManyOneWayRelationshipFromChild(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $one = 'one_' . uniqid();
        $two = 'two_' . uniqid();

        $database->createCollection(Collection::create(id: $one, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $two, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two));

        $database->deleteRelationship($two, $one);

        $relationship = $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two));

        $this->assertSame($two, $relationship->relatedCollection);

        $database->deleteCollection($one);
        $database->deleteCollection($two);
    }

    public function testRecreateOneToManyTwoWayRelationshipFromParent(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $one = 'one_' . uniqid();
        $two = 'two_' . uniqid();

        $database->createCollection(Collection::create(id: $one, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $two, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two, twoWay: true));

        $database->deleteRelationship($one, $two);

        $relationship = $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two, twoWay: true));

        $this->assertSame($two, $relationship->relatedCollection);

        $database->deleteCollection($one);
        $database->deleteCollection($two);
    }

    public function testRecreateOneToManyTwoWayRelationshipFromChild(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $one = 'one_' . uniqid();
        $two = 'two_' . uniqid();

        $database->createCollection(Collection::create(id: $one, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $two, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two, twoWay: true));

        $database->deleteRelationship($two, $one);

        $relationship = $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two, twoWay: true));

        $this->assertSame($two, $relationship->relatedCollection);

        $database->deleteCollection($one);
        $database->deleteCollection($two);
    }

    public function testRecreateOneToManyOneWayRelationshipFromParent(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $one = 'one_' . uniqid();
        $two = 'two_' . uniqid();

        $database->createCollection(Collection::create(id: $one, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));
        $database->createCollection(Collection::create(id: $two, attributes: [
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ]));

        $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two));

        $database->deleteRelationship($one, $two);

        $relationship = $database->createRelationship($one, Relationship::oneToMany(relatedCollection: $two));

        $this->assertSame($two, $relationship->relatedCollection);

        $database->deleteCollection($one);
        $database->deleteCollection($two);
    }

    public function testDeleteBulkDocumentsOneToManyRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->getDatabase()->createCollection(Collection::create(id: 'bulk_delete_person_o2m'));
        $this->getDatabase()->createCollection(Collection::create(id: 'bulk_delete_library_o2m'));

        $this->getDatabase()->createAttribute('bulk_delete_person_o2m', Attribute::string(key: 'name', required: true));
        $this->getDatabase()->createAttribute('bulk_delete_library_o2m', Attribute::string(key: 'name', required: true));
        $this->getDatabase()->createAttribute('bulk_delete_library_o2m', Attribute::string(key: 'area', required: true));

        // Restrict
        $this->getDatabase()->createRelationship('bulk_delete_person_o2m', Relationship::oneToMany(relatedCollection: 'bulk_delete_library_o2m'));

        $person1 = $this->getDatabase()->createDocument('bulk_delete_person_o2m', new Document([
            '$id' => 'person1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Person 1',
            'bulk_delete_library_o2m' => [
                [
                    '$id' => 'library1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 1',
                    'area' => 'Area 1',
                ],
                [
                    '$id' => 'library2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 2',
                    'area' => 'Area 2',
                ],
            ],
        ]));

        $person1 = $this->getDatabase()->getDocument('bulk_delete_person_o2m', 'person1');
        $libraries = $person1->getDocuments('bulk_delete_library_o2m');
        $this->assertCount(2, $libraries);

        // Delete person
        try {
            $this->getDatabase()->deleteDocuments('bulk_delete_person_o2m');
            $this->fail('Failed to throw exception');
        } catch (RestrictedException $e) {
            $this->assertEquals('Cannot delete document because it has at least one related document.', $e->getMessage());
        }

        // Restrict Cleanup
        $this->getDatabase()->deleteDocuments('bulk_delete_library_o2m');
        $this->assertCount(0, $this->getDatabase()->find('bulk_delete_library_o2m'));

        $this->getDatabase()->deleteDocuments('bulk_delete_person_o2m');
        $this->assertCount(0, $this->getDatabase()->find('bulk_delete_person_o2m'));

        // NULL
        $this->getDatabase()->updateRelationship(
            collection: 'bulk_delete_person_o2m',
            key: 'bulk_delete_library_o2m',
            update: new Update(onDelete: RelationshipDeleteAction::SetNull)
        );

        $person1 = $this->getDatabase()->createDocument('bulk_delete_person_o2m', new Document([
            '$id' => 'person1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Person 1',
            'bulk_delete_library_o2m' => [
                [
                    '$id' => 'library1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 1',
                    'area' => 'Area 1',
                ],
                [
                    '$id' => 'library2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 2',
                    'area' => 'Area 2',
                ],
            ],
        ]));

        $person1 = $this->getDatabase()->getDocument('bulk_delete_person_o2m', 'person1');
        $libraries = $person1->getDocuments('bulk_delete_library_o2m');
        $this->assertCount(2, $libraries);

        $this->getDatabase()->deleteDocuments('bulk_delete_library_o2m');
        $this->assertCount(0, $this->getDatabase()->find('bulk_delete_library_o2m'));

        $person = $this->getDatabase()->getDocument('bulk_delete_person_o2m', 'person1');
        $libraries = $person->getDocuments('bulk_delete_library_o2m');
        $this->assertEmpty($libraries);

        // NULL - Cleanup
        $this->getDatabase()->deleteDocuments('bulk_delete_person_o2m');
        $this->assertCount(0, $this->getDatabase()->find('bulk_delete_person_o2m'));

        // Cascade
        $this->getDatabase()->updateRelationship(
            collection: 'bulk_delete_person_o2m',
            key: 'bulk_delete_library_o2m',
            update: new Update(onDelete: RelationshipDeleteAction::Cascade)
        );

        $person1 = $this->getDatabase()->createDocument('bulk_delete_person_o2m', new Document([
            '$id' => 'person1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Person 1',
            'bulk_delete_library_o2m' => [
                [
                    '$id' => 'library1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 1',
                    'area' => 'Area 1',
                ],
                [
                    '$id' => 'library2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Library 2',
                    'area' => 'Area 2',
                ],
            ],
        ]));

        $person1 = $this->getDatabase()->getDocument('bulk_delete_person_o2m', 'person1');
        $libraries = $person1->getDocuments('bulk_delete_library_o2m');
        $this->assertCount(2, $libraries);

        $this->getDatabase()->deleteDocuments('bulk_delete_library_o2m');
        $this->assertCount(0, $this->getDatabase()->find('bulk_delete_library_o2m'));

        $person = $this->getDatabase()->getDocument('bulk_delete_person_o2m', 'person1');
        $libraries = $person->getDocuments('bulk_delete_library_o2m');
        $this->assertEmpty($libraries);
    }

    public function testOneToManyAndManyToOneDeleteRelationship(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $relation1 = 'relation1_' . uniqid();
        $relation2 = 'relation2_' . uniqid();

        $database->createCollection(Collection::create(id: $relation1));
        $database->createCollection(Collection::create(id: $relation2));

        $database->createRelationship($relation1, Relationship::oneToMany(relatedCollection: $relation2));

        $relation1Col = $database->getCollection($relation1);
        $this->assertCount(1, $relation1Col->attributes());
        $this->assertCount(0, $relation1Col->indexes());
        $relation2Col = $database->getCollection($relation2);
        $this->assertCount(1, $relation2Col->attributes());
        $this->assertCount(1, $relation2Col->indexes());

        $database->deleteRelationship($relation2, $relation1);

        $relation1Col = $database->getCollection($relation1);
        $this->assertCount(0, $relation1Col->attributes());
        $this->assertCount(0, $relation1Col->indexes());
        $relation2Col = $database->getCollection($relation2);
        $this->assertCount(0, $relation2Col->attributes());
        $this->assertCount(0, $relation2Col->indexes());

        $database->createRelationship($relation1, Relationship::manyToOne(relatedCollection: $relation2));

        $relation1Col = $database->getCollection($relation1);
        $this->assertCount(1, $relation1Col->attributes());
        $this->assertCount(1, $relation1Col->indexes());
        $relation2Col = $database->getCollection($relation2);
        $this->assertCount(1, $relation2Col->attributes());
        $this->assertCount(0, $relation2Col->indexes());

        $database->deleteRelationship($relation1, $relation2);

        $relation1Col = $database->getCollection($relation1);
        $this->assertCount(0, $relation1Col->attributes());
        $this->assertCount(0, $relation1Col->indexes());
        $relation2Col = $database->getCollection($relation2);
        $this->assertCount(0, $relation2Col->attributes());
        $this->assertCount(0, $relation2Col->indexes());

        $database->deleteCollection($relation1);
        $database->deleteCollection($relation2);
    }

    public function testUpdateParentAndChild_OneToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (
            ! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) ||
            ! $this->supportsBulkWrites()
        ) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parentCollection = 'parent_combined_o2m';
        $childCollection = 'child_combined_o2m';

        $database->createCollection(Collection::create(id: $parentCollection));
        $database->createCollection(Collection::create(id: $childCollection));

        $database->createAttribute($parentCollection, Attribute::string(key: 'name', required: true));
        $database->createAttribute($childCollection, Attribute::string(key: 'name', required: true));
        $database->createAttribute($childCollection, Attribute::integer(key: 'parentNumber'));

        $database->createRelationship($parentCollection, Relationship::oneToMany(relatedCollection: $childCollection, key: 'parentNumber'));

        $database->createDocument($parentCollection, new Document([
            '$id' => 'parent1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Parent 1',
        ]));

        $database->createDocument($childCollection, new Document([
            '$id' => 'child1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Child 1',
            'parentNumber' => null,
        ]));

        $database->updateDocuments(
            $parentCollection,
            new Document(['name' => 'Parent 1 Updated']),
            [Query::equal('$id', ['parent1'])]
        );

        $parentDoc = $database->getDocument($parentCollection, 'parent1');
        $this->assertEquals('Parent 1 Updated', $parentDoc->getAttribute('name'), 'Parent should be updated');

        $childDoc = $database->getDocument($childCollection, 'child1');
        $this->assertEquals('Child 1', $childDoc->getAttribute('name'), 'Child should remain unchanged');

        // invalid update to child
        try {
            $database->updateDocuments(
                $childCollection,
                new Document(['parentNumber' => 'not-a-number']),
                [Query::equal('$id', ['child1'])]
            );
            $this->fail('Expected exception was not thrown for invalid parentNumber type');
        } catch (\Throwable $e) {
            $this->assertInstanceOf(Structure::class, $e);
        }

        // parent remains unaffected
        $parentDocAfter = $database->getDocument($parentCollection, 'parent1');
        $this->assertEquals('Parent 1 Updated', $parentDocAfter->getAttribute('name'), 'Parent should not be affected by failed child update');

        $database->deleteCollection($parentCollection);
        $database->deleteCollection($childCollection);
    }

    public function testDeleteDocumentsRelationshipErrorDoesNotDeleteParent_OneToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parentCollection = 'parent_relationship_error_one_to_many';
        $childCollection = 'child_relationship_error_one_to_many';

        $database->createCollection(Collection::create(id: $parentCollection));
        $database->createCollection(Collection::create(id: $childCollection));
        $database->createAttribute($parentCollection, Attribute::string(key: 'name', required: true));
        $database->createAttribute($childCollection, Attribute::string(key: 'name', required: true));

        $database->createRelationship($parentCollection, Relationship::oneToMany(relatedCollection: $childCollection));

        $parent = $database->createDocument($parentCollection, new Document([
            '$id' => 'parent1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            'name' => 'Parent 1',
            $childCollection => [
                [
                    '$id' => 'child1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any()),
                    ],
                    'name' => 'Child 1',
                ],
            ],
        ]));

        try {
            $database->deleteDocuments($parentCollection, [Query::equal('$id', ['parent1'])]);
            $this->fail('Expected exception was not thrown');
        } catch (RestrictedException $e) {
            $this->assertEquals('Cannot delete document because it has at least one related document.', $e->getMessage());
        }
        $parentDoc = $database->getDocument($parentCollection, 'parent1');
        $childDoc = $database->getDocument($childCollection, 'child1');
        $this->assertFalse($parentDoc->isEmpty(), 'Parent should not be deleted');
        $this->assertFalse($childDoc->isEmpty(), 'Child should not be deleted');
        $database->deleteCollection($parentCollection);
        $database->deleteCollection($childCollection);
    }

    public function testPartialBatchUpdateWithRelationships(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $products = 'products_' . uniqid();
        $categories = 'categories_' . uniqid();

        $database->createCollection(Collection::create(id: $products));
        $database->createCollection(Collection::create(id: $categories));

        $database->createAttribute($products, Attribute::string(key: 'name', required: true));
        $database->createAttribute($products, Attribute::double(key: 'price', required: true));
        $database->createAttribute($categories, Attribute::string(key: 'name', required: true));

        $database->createRelationship($categories, Relationship::oneToMany(
            relatedCollection: $products,
            twoWay: true,
            key: 'products',
            twoWayKey: 'category'
        ));

        // Create category with products
        $database->createDocument($categories, new Document([
            '$id' => 'electronics',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Electronics',
            'products' => [
                [
                    '$id' => 'product1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Laptop',
                    'price' => 999.99,
                ],
                [
                    '$id' => 'product2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Mouse',
                    'price' => 25.50,
                ],
            ],
        ]));

        // Verify initial state
        $product1 = $database->getDocument($products, 'product1');
        $this->assertEquals('Laptop', $product1->getAttribute('name'));
        $this->assertEquals(999.99, $product1->getAttribute('price'));
        $this->assertEquals('electronics', $product1->getDocument('category')->getId());

        $product2 = $database->getDocument($products, 'product2');
        $this->assertEquals('Mouse', $product2->getAttribute('name'));
        $this->assertEquals(25.50, $product2->getAttribute('price'));
        $this->assertEquals('electronics', $product2->getDocument('category')->getId());

        // Perform a BATCH partial update - ONLY update price, NOT the category relationship
        $database->updateDocuments(
            $products,
            new Document([
                'price' => 50.00,
            ]),
            [Query::equal('$id', ['product1', 'product2'])]
        );

        // Verify that prices were updated but category relationships were preserved
        $product1After = $database->getDocument($products, 'product1');
        $this->assertEquals('Laptop', $product1After->getAttribute('name'), 'Product name should be preserved');
        $this->assertEquals(50.00, $product1After->getAttribute('price'), 'Price should be updated');

        // This is the critical assertion - the category relationship should still exist after batch partial update
        $categoryAfter = $product1After->getDocument('category');
        $this->assertFalse($categoryAfter->isEmpty(), 'Category relationship should be preserved after batch partial update');
        $this->assertEquals('electronics', $categoryAfter->getId(), 'Category should still be electronics');

        $product2After = $database->getDocument($products, 'product2');
        $this->assertEquals('Mouse', $product2After->getAttribute('name'), 'Product name should be preserved');
        $this->assertEquals(50.00, $product2After->getAttribute('price'), 'Price should be updated');
        $this->assertEquals('electronics', $product2After->getDocument('category')->getId(), 'Category should still be electronics');

        // Verify the reverse relationship is still intact
        $category = $database->getDocument($categories, 'electronics');
        $productsArr = $category->getDocuments('products');
        $this->assertCount(2, $productsArr, 'Category should still have 2 products');
        $this->assertEquals('product1', $productsArr[0]->getId());
        $this->assertEquals('product2', $productsArr[1]->getId());

        $database->deleteCollection($products);
        $database->deleteCollection($categories);
    }

    public function testPartialUpdateOnlyRelationship(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authors = 'authors_' . uniqid();
        $books = 'books_' . uniqid();

        $database->createCollection(Collection::create(id: $authors));
        $database->createCollection(Collection::create(id: $books));

        $database->createAttribute($authors, Attribute::string(key: 'name', required: true));
        $database->createAttribute($authors, Attribute::string(key: 'bio', size: 1000));
        $database->createAttribute($books, Attribute::string(key: 'title', required: true));

        $database->createRelationship($authors, Relationship::oneToMany(
            relatedCollection: $books,
            twoWay: true,
            key: 'books',
            twoWayKey: 'author'
        ));

        // Create author with one book
        $database->createDocument($authors, new Document([
            '$id' => 'author1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'John Doe',
            'bio' => 'A great author',
            'books' => [
                [
                    '$id' => 'book1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'title' => 'First Book',
                ],
            ],
        ]));

        // Create a second book independently
        $database->createDocument($books, new Document([
            '$id' => 'book2',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'title' => 'Second Book',
        ]));

        // Verify initial state
        $author = $database->getDocument($authors, 'author1');
        $this->assertEquals('John Doe', $author->getAttribute('name'));
        $this->assertEquals('A great author', $author->getAttribute('bio'));
        $this->assertCount(1, $author->getDocuments('books'));
        $this->assertEquals('book1', $author->getDocuments('books')[0]->getId());

        // Partial update that ONLY changes the relationship (adds book2 to the author)
        $database->updateDocument($authors, 'author1', new Document([
            '$id' => 'author1',
            '$collection' => $authors,
            'books' => ['book1', 'book2'],
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));

        // Verify that the relationship was updated but other fields preserved
        $authorAfter = $database->getDocument($authors, 'author1');
        $this->assertEquals('John Doe', $authorAfter->getAttribute('name'), 'Name should be preserved');
        $this->assertEquals('A great author', $authorAfter->getAttribute('bio'), 'Bio should be preserved');
        $this->assertCount(2, $authorAfter->getDocuments('books'), 'Should now have 2 books');

        $bookIds = \array_map(fn ($book) => $book->getId(), $authorAfter->getDocuments('books'));
        $this->assertContains('book1', $bookIds);
        $this->assertContains('book2', $bookIds);

        // Verify reverse relationships
        $book1 = $database->getDocument($books, 'book1');
        $this->assertEquals('author1', $book1->getDocument('author')->getId());

        $book2 = $database->getDocument($books, 'book2');
        $this->assertEquals('author1', $book2->getDocument('author')->getId());

        $database->deleteCollection($authors);
        $database->deleteCollection($books);
    }

    public function testPartialUpdateBothDataAndRelationship(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $teams = 'teams_' . uniqid();
        $players = 'players_' . uniqid();

        $database->createCollection(Collection::create(id: $teams));
        $database->createCollection(Collection::create(id: $players));

        $database->createAttribute($teams, Attribute::string(key: 'name', required: true));
        $database->createAttribute($teams, Attribute::string(key: 'city', required: true));
        $database->createAttribute($teams, Attribute::integer(key: 'founded'));
        $database->createAttribute($players, Attribute::string(key: 'name', required: true));

        $database->createRelationship($teams, Relationship::oneToMany(
            relatedCollection: $players,
            twoWay: true,
            key: 'players',
            twoWayKey: 'team'
        ));

        // Create team with players
        $database->createDocument($teams, new Document([
            '$id' => 'team1',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'The Warriors',
            'city' => 'San Francisco',
            'founded' => 1946,
            'players' => [
                [
                    '$id' => 'player1',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Player One',
                ],
                [
                    '$id' => 'player2',
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::update(Role::any()),
                    ],
                    'name' => 'Player Two',
                ],
            ],
        ]));

        // Create an additional player
        $database->createDocument($players, new Document([
            '$id' => 'player3',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'Player Three',
        ]));

        // Verify initial state
        $team = $database->getDocument($teams, 'team1');
        $this->assertEquals('The Warriors', $team->getAttribute('name'));
        $this->assertEquals('San Francisco', $team->getAttribute('city'));
        $this->assertEquals(1946, $team->getAttribute('founded'));
        $this->assertCount(2, $team->getDocuments('players'));

        // Partial update that changes BOTH flat data (city) AND relationship (players)
        // Do NOT update name or founded
        $database->updateDocument($teams, 'team1', new Document([
            '$id' => 'team1',
            '$collection' => $teams,
            'city' => 'Oakland', // Update flat data
            'players' => ['player1', 'player3'], // Update relationship (replace player2 with player3)
            // NOTE: We deliberately do NOT include 'name' or 'founded'
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ]));

        // Verify that both updates worked and other fields preserved
        $teamAfter = $database->getDocument($teams, 'team1');
        $this->assertEquals('The Warriors', $teamAfter->getAttribute('name'), 'Name should be preserved');
        $this->assertEquals('Oakland', $teamAfter->getAttribute('city'), 'City should be updated');
        $this->assertEquals(1946, $teamAfter->getAttribute('founded'), 'Founded should be preserved');
        $this->assertCount(2, $teamAfter->getDocuments('players'), 'Should still have 2 players');

        $playerIds = \array_map(fn ($player) => $player->getId(), $teamAfter->getDocuments('players'));
        $this->assertContains('player1', $playerIds, 'Should still have player1');
        $this->assertContains('player3', $playerIds, 'Should now have player3');
        $this->assertNotContains('player2', $playerIds, 'Should no longer have player2');

        // Verify reverse relationships
        $player1 = $database->getDocument($players, 'player1');
        $this->assertEquals('team1', $player1->getDocument('team')->getId());

        $player2 = $database->getDocument($players, 'player2');
        $this->assertNull($player2->getAttribute('team'), 'Player2 should no longer have a team');

        $player3 = $database->getDocument($players, 'player3');
        $this->assertEquals('team1', $player3->getDocument('team')->getId());

        $database->deleteCollection($teams);
        $database->deleteCollection($players);
    }

    public function testPartialUpdateOneToManyChildSide(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $blogs = 'blogs_' . uniqid();
        $posts = 'posts_' . uniqid();

        $database->createCollection(Collection::create(id: $blogs));
        $database->createCollection(Collection::create(id: $posts));

        $database->createAttribute($blogs, Attribute::string(key: 'title', required: true));
        $database->createAttribute($blogs, Attribute::string(key: 'description', size: 1000));
        $database->createAttribute($posts, Attribute::string(key: 'title', required: true));
        $database->createAttribute($posts, Attribute::integer(key: 'views'));

        $database->createRelationship($blogs, Relationship::oneToMany(
            relatedCollection: $posts,
            twoWay: true,
            key: 'posts',
            twoWayKey: 'blog'
        ));

        // Create blog with posts
        $database->createDocument($blogs, new Document([
            '$id' => 'blog1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Tech Blog',
            'description' => 'A blog about technology',
            'posts' => [
                ['$id' => 'post1', '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())], 'title' => 'Post 1', 'views' => 100],
            ],
        ]));

        // Partial update from child (post) side - update views only, preserve blog relationship
        $database->updateDocument($posts, 'post1', new Document([
            '$id' => 'post1',
            '$collection' => $posts,
            'views' => 200,
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
        ]));

        $post = $database->getDocument($posts, 'post1');
        $this->assertEquals('Post 1', $post->getAttribute('title'), 'Title should be preserved');
        $this->assertEquals(200, $post->getAttribute('views'), 'Views should be updated');
        $this->assertEquals('blog1', $post->getDocument('blog')->getId(), 'Blog relationship should be preserved');

        $database->deleteCollection($blogs);
        $database->deleteCollection($posts);
    }

    public function testPartialUpdateWithStringIdsVsDocuments(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $libraries = 'libraries_' . uniqid();
        $booksLib = 'books_lib_' . uniqid();

        $database->createCollection(Collection::create(id: $libraries));
        $database->createCollection(Collection::create(id: $booksLib));

        $database->createAttribute($libraries, Attribute::string(key: 'name', required: true));
        $database->createAttribute($libraries, Attribute::string(key: 'location'));
        $database->createAttribute($booksLib, Attribute::string(key: 'title', required: true));

        $database->createRelationship($libraries, Relationship::oneToMany(
            relatedCollection: $booksLib,
            twoWay: true,
            key: 'books',
            twoWayKey: 'library'
        ));

        // Create library with books
        $database->createDocument($libraries, new Document([
            '$id' => 'lib1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Central Library',
            'location' => 'Downtown',
            'books' => [
                ['$id' => 'book1', '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())], 'title' => 'Book One'],
            ],
        ]));

        // Create standalone book
        $database->createDocument($booksLib, new Document([
            '$id' => 'book2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Book Two',
        ]));

        // Partial update using STRING IDs for relationship
        $database->updateDocument($libraries, 'lib1', new Document([
            '$id' => 'lib1',
            '$collection' => $libraries,
            'books' => ['book1', 'book2'],
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
        ]));

        $lib = $database->getDocument($libraries, 'lib1');
        $this->assertEquals('Central Library', $lib->getAttribute('name'), 'Name should be preserved');
        $this->assertEquals('Downtown', $lib->getAttribute('location'), 'Location should be preserved');
        $this->assertCount(2, $lib->getDocuments('books'), 'Should have 2 books');

        // Create another standalone book
        $database->createDocument($booksLib, new Document([
            '$id' => 'book3',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'Book Three',
        ]));

        // Partial update using DOCUMENT OBJECTS for relationship
        $database->updateDocument($libraries, 'lib1', new Document([
            '$id' => 'lib1',
            '$collection' => $libraries,
            'books' => [
                new Document(['$id' => 'book1']),
                new Document(['$id' => 'book3']),
            ],
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
        ]));

        $lib = $database->getDocument($libraries, 'lib1');
        $this->assertEquals('Central Library', $lib->getAttribute('name'), 'Name should be preserved');
        $this->assertEquals('Downtown', $lib->getAttribute('location'), 'Location should be preserved');
        $this->assertCount(2, $lib->getDocuments('books'), 'Should have 2 books');

        $bookIds = \array_map(fn ($book) => $book->getId(), $lib->getDocuments('books'));
        $this->assertContains('book1', $bookIds);
        $this->assertContains('book3', $bookIds);

        $database->deleteCollection($libraries);
        $database->deleteCollection($booksLib);
    }

    public function testOneToManyRelationshipWithArrayOperators(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $database->getAdapter()->supports(Capability::Operators)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $database->createCollection(Collection::create(id: 'operator_author'));
        $database->createCollection(Collection::create(id: 'operator_article'));

        $database->createAttribute('operator_author', Attribute::string(key: 'name', required: true));
        $database->createAttribute('operator_article', Attribute::string(key: 'title', required: true));

        $database->createRelationship('operator_author', Relationship::oneToMany(
            relatedCollection: 'operator_article',
            twoWay: true,
            key: 'articles',
            twoWayKey: 'author',
        ));

        $permissions = [
            Permission::read(Role::any()),
            Permission::update(Role::any()),
        ];

        foreach (['article1' => 'Article 1', 'article2' => 'Article 2', 'article3' => 'Article 3'] as $id => $title) {
            $database->createDocument('operator_article', new Document([
                '$id' => $id,
                '$permissions' => $permissions,
                'title' => $title,
            ]));
        }

        $database->createDocument('operator_author', new Document([
            '$id' => 'author1',
            '$permissions' => $permissions,
            'name' => 'Author 1',
            'articles' => ['article1'],
        ]));

        $articleIds = function () use ($database): array {
            $ids = \array_map(
                fn (Document $article): string => $article->getId(),
                $database->getDocument('operator_author', 'author1')->getDocuments('articles'),
            );
            \sort($ids);

            return $ids;
        };

        $this->assertSame(['article1'], $articleIds());

        $database->updateDocument('operator_author', 'author1', new Document([
            'articles' => Operator::arrayAppend(['article2']),
        ]));
        $this->assertSame(['article1', 'article2'], $articleIds());

        $database->updateDocument('operator_author', 'author1', new Document([
            'articles' => Operator::arrayRemove('article1'),
        ]));
        $this->assertSame(['article2'], $articleIds());
        $this->assertNull($database->getDocument('operator_article', 'article1')->getAttribute('author'));
        $this->assertSame('author1', $database->getDocument('operator_article', 'article2')->getDocument('author')->getId());

        $database->deleteCollection('operator_author');
        $database->deleteCollection('operator_article');
    }

    /**
     * Deleting the parent must clear the child foreign keys even when the delete ran through a select query.
     */
    public function testOneToManySetNullAfterSelectDelete(): void
    {
        $database = static::getDatabase();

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

        $database->createCollection(Collection::create(id: 'otm_select_parent', permissions: $collectionPermissions, documentSecurity: true));
        $database->createCollection(Collection::create(id: 'otm_select_child', permissions: $collectionPermissions, documentSecurity: true));
        $database->createAttribute('otm_select_parent', Attribute::string(key: 'name', size: 255));
        $database->createAttribute('otm_select_child', Attribute::string(key: 'name', size: 255));

        $database->createRelationship('otm_select_parent', Relationship::oneToMany(
            relatedCollection: 'otm_select_child',
            twoWay: true,
            key: 'child',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $database->createDocument('otm_select_child', new Document([
            '$id' => 'child1',
            '$permissions' => $documentPermissions,
            'name' => 'Child',
        ]));

        $database->createDocument('otm_select_parent', new Document([
            '$id' => 'parent1',
            '$permissions' => $documentPermissions,
            'name' => 'Parent',
            'child' => ['child1'],
        ]));

        // A select query turns relationship population off, so the deleted document
        // reaches deleteSetNull() without its relationship value
        $database->deleteDocuments('otm_select_parent', [
            Query::select(['$id', 'name']),
            Query::equal('$id', ['parent1']),
        ]);

        $survivor = $database->getDocument('otm_select_child', 'child1');
        $this->assertFalse($survivor->isEmpty());
        $this->assertNull($survivor->getAttribute('parent'));
    }

    public function testOneToManySetNullClearsMoreReferencesThanTheQueryValueLimit(): void
    {
        $database = static::getDatabase();

        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: 'otm_setnull_limit_parent', permissions: $permissions));
        $database->createCollection(Collection::create(id: 'otm_setnull_limit_child', permissions: $permissions));

        $database->createRelationship('otm_setnull_limit_parent', Relationship::oneToMany(
            relatedCollection: 'otm_setnull_limit_child',
            twoWay: true,
            key: 'children',
            twoWayKey: 'parent',
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $childIds = ['child1', 'child2', 'child3'];
        foreach ($childIds as $childId) {
            $database->createDocument('otm_setnull_limit_child', new Document(['$id' => $childId]));
        }

        $database->createDocument('otm_setnull_limit_parent', new Document([
            '$id' => 'parent1',
            'children' => $childIds,
        ]));

        $max = $database->getMaxQueryValues();
        $database->setMaxQueryValues(2);

        try {
            $database->deleteDocument('otm_setnull_limit_parent', 'parent1');
        } finally {
            $database->setMaxQueryValues($max);
        }

        foreach ($childIds as $childId) {
            $child = $database->getDocument('otm_setnull_limit_child', $childId);
            $this->assertFalse($child->isEmpty());
            $this->assertNull($child->getAttribute('parent'));
        }
    }

    public function testDeleteDocumentsWithASelectCascadesToChildren_OneToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parentCollection = 'o2m_select_cascade_parent';
        $childCollection = 'o2m_select_cascade_child';
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: $parentCollection, permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: $childCollection, permissions: $permissions, documentSecurity: false));
        $database->createAttribute($parentCollection, Attribute::string(key: 'name', size: 64));
        $database->createRelationship($parentCollection, Relationship::oneToMany(relatedCollection: $childCollection, twoWay: true, key: 'children', twoWayKey: 'parent', onDelete: RelationshipDeleteAction::Cascade));

        foreach (['1', '2'] as $suffix) {
            $database->createDocument($parentCollection, new Document(['$id' => "parent{$suffix}"]));
            $database->createDocument($childCollection, new Document(['$id' => "child{$suffix}", 'parent' => "parent{$suffix}"]));
        }

        $deleted = $database->deleteDocuments($parentCollection, [Query::equal('$id', ['parent2']), Query::select(['$id', 'name'])]);

        $this->assertSame(1, $deleted);
        $this->assertSame(['parent1'], \array_map(fn (Document $document) => $document->getId(), $database->find($parentCollection, [Query::orderAsc('$id')])));
        $this->assertSame(['child1'], \array_map(fn (Document $document) => $document->getId(), $database->find($childCollection, [Query::orderAsc('$id')])), "The deleted parent's child must be deleted with it");

        $database->deleteCollection($parentCollection);
        $database->deleteCollection($childCollection);
    }

    public function testDeleteDocumentsWithASelectHonoursRestrict_OneToMany(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! ($database->getAdapter()->hasFeature(Feature\Relationships::class)) || ! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $parentCollection = 'o2m_select_restrict_parent';
        $childCollection = 'o2m_select_restrict_child';
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $database->createCollection(Collection::create(id: $parentCollection, permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: $childCollection, permissions: $permissions, documentSecurity: false));
        $database->createAttribute($parentCollection, Attribute::string(key: 'name', size: 64));
        $database->createRelationship($parentCollection, Relationship::oneToMany(relatedCollection: $childCollection, twoWay: true, key: 'children', twoWayKey: 'parent', onDelete: RelationshipDeleteAction::Restrict));

        foreach (['1', '2'] as $suffix) {
            $database->createDocument($parentCollection, new Document(['$id' => "parent{$suffix}"]));
            $database->createDocument($childCollection, new Document(['$id' => "child{$suffix}", 'parent' => "parent{$suffix}"]));
        }

        try {
            $database->deleteDocuments($parentCollection, [Query::equal('$id', ['parent2']), Query::select(['$id', 'name'])]);
            $this->fail('Deleting a parent with a related document must be restricted');
        } catch (RestrictedException $exception) {
            $this->assertSame('Cannot delete document because it has at least one related document.', $exception->getMessage());
        }

        $this->assertSame(['parent1', 'parent2'], \array_map(fn (Document $document) => $document->getId(), $database->find($parentCollection, [Query::orderAsc('$id')])));
        $this->assertSame(['child1', 'child2'], \array_map(fn (Document $document) => $document->getId(), $database->find($childCollection, [Query::orderAsc('$id')])));

        $database->deleteCollection($parentCollection);
        $database->deleteCollection($childCollection);
    }

    public function testUnlinkingAOneToManyDocumentNeedsUpdatePermission(): void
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
        ]));
        $database->createCollection(Collection::create(id: $children, permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: true));
        $database->createRelationship($parents, Relationship::oneToMany(relatedCollection: $children, key: 'children', twoWay: true, twoWayKey: 'parent', onDelete: RelationshipDeleteAction::SetNull));

        $database->createDocument($children, new Document([
            '$id' => 'locked',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::user('childOwner'))],
        ]));
        $database->getAuthorization()->skip(fn () => $database->createDocument($parents, new Document(['$id' => 'parent1', 'children' => ['locked']])));

        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            // The pre-check must refuse what updateDocument() refuses
            try {
                $database->authorizeUpdate($parents, $database->getDocument($parents, 'parent1'), new Document(['children' => []]));
                $this->fail('authorizeUpdate() must refuse unlinking a one-to-many document the caller cannot update');
            } catch (AuthorizationException) {
            }

            // Unlinking writes the child's own parent key, so it needs the same update permission as linking it
            try {
                $database->updateDocument($parents, 'parent1', new Document(['children' => []]));
                $this->fail('Unlinking a one-to-many document the caller cannot update must be refused');
            } catch (AuthorizationException) {
            }
            $parent = $database->getDocument($children, 'locked')->getAttribute('parent');
            $this->assertInstanceOf(Document::class, $parent);
            $this->assertSame('parent1', $parent->getId());

            $authorization->addRole(Role::user('childOwner')->toString());

            $database->authorizeUpdate($parents, $database->getDocument($parents, 'parent1'), new Document(['children' => []]));
            $database->updateDocument($parents, 'parent1', new Document(['children' => []]));
            $this->assertNull($database->getDocument($children, 'locked')->getAttribute('parent'));
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }

            $database->deleteCollection($parents);
            $database->deleteCollection($children);
        }
    }
}
