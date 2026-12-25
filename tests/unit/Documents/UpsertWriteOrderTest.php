<?php

namespace Tests\Unit\Documents;

use PDO;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

/**
 * An upsert writes its documents in the order given, so a batch may hand a unique value from a stored document it
 * updates to a document it creates after it.
 */
final class UpsertWriteOrderTest extends TestCase
{
    private const string COLLECTION = 'coupons';

    public function testABatchCanMoveAUniqueValueFromAnUpdatedDocumentToACreatedOne(): void
    {
        $database = (new Database(new SQLite(new PDO('sqlite::memory:')), new Cache(new None())))
            ->setDatabase('order')
            ->setNamespace('upsert_order_'.\uniqid())
            ->setAuthorization(new Authorization());
        $database->create();
        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [Attribute::string(key: 'code', size: 32)],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            documentSecurity: false,
        ));
        $database->createIndex(self::COLLECTION, Index::unique(key: 'codeUnique', attributes: ['code'], lengths: [32]));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'first', 'code' => 'old']));

        $upserted = $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'first', 'code' => 'new']),
            new Document([Document::ID => 'second', 'code' => 'old']),
        ]);

        $this->assertSame(2, $upserted);
        $this->assertSame('new', $database->getDocument(self::COLLECTION, 'first')->getAttribute('code'));
        $this->assertSame('old', $database->getDocument(self::COLLECTION, 'second')->getAttribute('code'));
    }
}
