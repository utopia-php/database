<?php

namespace Tests\Unit;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Feature\Upserts;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Permission;
use Utopia\Database\Role;

/**
 * What a filter registered with Database::addFilter() is told about the value it transforms: the attribute key and
 * the collection id, on encode as on decode, on single and bulk writes alike.
 */
final class FilterArgumentsTest extends TestCase
{
    private const string COLLECTION = 'secrets';

    private const string RECORDING = 'recordArguments';

    private const string LEGACY = 'legacyThreeArguments';

    /**
     * The trailing arguments of every encode call, as [attribute, collection].
     *
     * @var list<array{mixed, mixed}>
     */
    private static array $encoded = [];

    /**
     * The trailing arguments of every decode call, as [attribute, collection].
     *
     * @var list<array{mixed, mixed}>
     */
    private static array $decoded = [];

    /**
     * @return array<string, array{\Closure(): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory()],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:'))],
        ];
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreateEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());

        self::$encoded = [];
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        $this->assertEqualsCanonicalizing([['token', self::COLLECTION], ['code', self::COLLECTION]], self::$encoded);
        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('enc:secrets:token:a', $stored->getAttribute('token'));
        $this->assertSame('enc:secrets:code:b', $stored->getAttribute('code'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testDecodeReceivesTheCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        self::$decoded = [];
        $read = $database->getDocument(self::COLLECTION, 'one');

        $this->assertEqualsCanonicalizing([['token', self::COLLECTION], ['code', self::COLLECTION]], self::$decoded);
        $this->assertSame('a', $read->getAttribute('token'));
        $this->assertSame('b', $read->getAttribute('code'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testBulkUpdateEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'two', 'token' => 'c', 'code' => 'd']));

        self::$encoded = [];
        $updated = $database->updateDocuments(self::COLLECTION, new Document(['token' => 'z']));

        $this->assertSame(2, $updated);
        $this->assertSame([['token', self::COLLECTION]], self::$encoded);
        foreach (['one', 'two'] as $id) {
            $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, $id));
            $this->assertSame('enc:secrets:token:z', $stored->getAttribute('token'), "Row {$id} kept the old token");
        }
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testUpsertEncodesWithTheAttributeAndCollection(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        if (! $database->getAdapter()->hasFeature(Upserts::class)) {
            $this->markTestSkipped('The adapter does not support upserts');
        }
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b']));

        self::$encoded = [];
        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'one', 'token' => 'x', 'code' => 'b', Document::PERMISSIONS => [Permission::read(Role::any())]]),
        ]);

        $this->assertContains(['token', self::COLLECTION], self::$encoded);
        $this->assertNotContains(['', ''], self::$encoded);
        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('enc:secrets:token:x', $stored->getAttribute('token'));
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testThreeArgumentFilterStillEncodesAndDecodes(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'token' => 'a', 'code' => 'b', 'note' => 'hello']));
        $database->updateDocuments(self::COLLECTION, new Document(['note' => 'bulk']));

        $stored = $database->skipFilters(fn () => $database->getDocument(self::COLLECTION, 'one'));
        $this->assertSame('legacy:bulk', $stored->getAttribute('note'));
        $this->assertSame('bulk', $database->getDocument(self::COLLECTION, 'one')->getAttribute('note'));
    }

    private function database(Adapter $adapter): Database
    {
        Database::addFilter(
            self::RECORDING,
            static function (mixed $value, Document $document, Database $database, mixed $attribute = null, mixed $collection = null): mixed {
                self::$encoded[] = [$attribute, $collection];

                return 'enc:'.$collection.':'.$attribute.':'.$value;
            },
            static function (mixed $value, Document $document, Database $database, mixed $attribute = null, mixed $collection = null): mixed {
                self::$decoded[] = [$attribute, $collection];
                $prefix = 'enc:'.$collection.':'.$attribute.':';
                if (! \is_string($value) || ! \str_starts_with($value, $prefix)) {
                    throw new \RuntimeException("Value {$value} was not encoded for {$collection}.{$attribute}");
                }

                return \substr($value, \strlen($prefix));
            },
        );

        // A filter written against the three-argument encode, with a fixed arity.
        Database::addFilter(
            self::LEGACY,
            static fn (mixed $value, Document $document, Database $database): mixed => 'legacy:'.$value,
            static fn (mixed $value, Document $document, Database $database): mixed => \substr((string) $value, \strlen('legacy:')),
        );

        $database = new Database($adapter, new Cache(new None()));
        $database->setDatabase('filters')->setNamespace('arguments_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [
                Attribute::string(key: 'token', size: 128, filters: [self::RECORDING]),
                Attribute::string(key: 'code', size: 128, filters: [self::RECORDING]),
                Attribute::string(key: 'note', size: 128, required: false, filters: [self::LEGACY]),
            ],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ));

        return $database;
    }
}
