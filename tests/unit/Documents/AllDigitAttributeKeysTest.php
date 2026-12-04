<?php

namespace Tests\Unit\Documents;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Duplicate;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

/**
 * PHP turns an all-digit array key such as '0' or '333' into an integer, so a row read
 * with PDO::FETCH_ASSOC carries such a column under an integer key. Every read, update
 * and copy must keep it as the attribute it is.
 */
final class AllDigitAttributeKeysTest extends TestCase
{
    private const string COLLECTION = 'digits';

    /**
     * @return array<string, array{\Closure(): Adapter, bool}>
     */
    public static function adapters(): array
    {
        return [
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), false],
            'sqlite shared tables' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), true],
            'sqlite fetching assoc' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:', options: [PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC])), false],
            'memory' => [static fn (): Adapter => new Memory(), false],
        ];
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testReadsReturnTheStoredValues(\Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createDocument(self::COLLECTION, $this->document('one', 'first', 'zero', 'three'));
        $database->createDocuments(self::COLLECTION, [$this->document('two', 'second', 'nought', 'thirty')]);

        $this->assertSame(['first', 'zero', 'three'], $this->values($database->getDocument(self::COLLECTION, 'one')));
        $this->assertSame(
            [['first', 'zero', 'three'], ['second', 'nought', 'thirty']],
            \array_map($this->values(...), $database->find(self::COLLECTION, [Query::orderAsc('title')])),
        );
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testUpdatesKeepAndTargetTheRightAttribute(\Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createDocument(self::COLLECTION, $this->document('one', 'first', 'zero', 'three'));
        $database->createDocument(self::COLLECTION, $this->document('two', 'second', 'nought', 'thirty'));

        $database->updateDocument(self::COLLECTION, 'one', new Document(['title' => 'renamed']));
        $this->assertSame(['renamed', 'zero', 'three'], $this->values($database->getDocument(self::COLLECTION, 'one')), 'An update of another attribute keeps the all-digit ones');

        $database->updateDocument(self::COLLECTION, 'one', (new Document())->setAttribute('333', 'changed'));
        $this->assertSame(['renamed', 'zero', 'changed'], $this->values($database->getDocument(self::COLLECTION, 'one')), 'An update of 333 lands on 333, not on 0');

        $database->updateDocuments(self::COLLECTION, (new Document())->setAttribute('333', 'bulk'), [Query::equal('$id', ['two'])]);
        $this->assertSame(['second', 'nought', 'bulk'], $this->values($database->getDocument(self::COLLECTION, 'two')));
    }

    public function testACopyFromADedicatedToASharedDatabaseCarriesTheValues(): void
    {
        $source = $this->database(new SQLite(new PDO('sqlite::memory:')), false);
        $destination = $this->database(new SQLite(new PDO('sqlite::memory:')), true);
        $source->createDocument(self::COLLECTION, $this->document('one', 'first', 'zero', 'three'));

        $destination->createDocuments(self::COLLECTION, $source->find(self::COLLECTION));

        $this->assertSame(['first', 'zero', 'three'], $this->values($destination->getDocument(self::COLLECTION, 'one')));
    }

    public function testABulkUpdateCannotDuplicateAUniqueAllDigitAttribute(): void
    {
        $database = $this->database(new Memory(), false, [Index::unique('_unique_333', ['333'])]);
        $database->createDocument(self::COLLECTION, $this->document('one', 'first', 'zero', 'three'));
        $database->createDocument(self::COLLECTION, $this->document('two', 'second', 'nought', 'thirty'));

        $this->expectException(Duplicate::class);
        $database->updateDocuments(self::COLLECTION, (new Document())->setAttribute('333', 'three'), [Query::equal('$id', ['two'])]);
    }

    /**
     * @param  list<Index>  $indexes
     */
    private function database(Adapter $adapter, bool $shared, array $indexes = []): Database
    {
        $database = new Database($adapter, new Cache(new None()));
        $database->setAuthorization(new Authorization())->setNamespace('digits')->setDatabase('digits');

        if ($shared) {
            $database->setSharedTables(true)->setTenant(7);
        }

        $database->create();
        $database->getAuthorization()->disable();
        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [
                Attribute::string('title', 64),
                Attribute::string('0', 64),
                Attribute::string('333', 64),
            ],
            indexes: $indexes,
            permissions: [Permission::read(Role::any())],
        ));

        return $database;
    }

    private function document(string $id, string $title, string $zero, string $three): Document
    {
        return (new Document(['$id' => $id, 'title' => $title, '$permissions' => []]))
            ->setAttribute('0', $zero)
            ->setAttribute('333', $three);
    }

    /**
     * @return list<mixed>
     */
    private function values(Document $document): array
    {
        return [$document->getAttribute('title'), $document->getAttribute('0'), $document->getAttribute('333')];
    }
}
