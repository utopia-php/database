<?php

namespace Tests\Unit;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

use function Swoole\Coroutine\run;

class StoredValueCacheTest extends TestCase
{
    /** @var array<string, array{encode: callable, decode: callable, signature: string}> */
    private array $filters;

    private bool $defaultsRegistered;

    private Adapter $adapter;

    private StoredValueCache $store;

    private Database $database;

    /** @var array<string> */
    private static array $decoded = [];

    #[\Override]
    protected function setUp(): void
    {
        $this->filters = FilterRegistry::filters();
        $this->defaultsRegistered = FilterRegistry::defaultsRegistered();

        Database::addFilter(
            'encrypt',
            static fn (mixed $value): string => 'wrapped('.\base64_encode(\is_string($value) ? $value : '').')',
            static function (mixed $value, Document $document, Database $database, string $attribute, string $collection): mixed {
                if (! \is_string($value)) {
                    return $value;
                }
                self::$decoded[] = $collection.'.'.$attribute.'@'.$document->getId();

                return \str_starts_with($value, 'wrapped(') ? \base64_decode(\substr($value, 8, -1)) : false;
            },
        );
        Database::addFilter(
            'children',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): array => $database->getAuthorization()->skip(
                fn (): array => $database->find('children', [Query::equal('parent', [$document->getId()])])
            ),
        );
        self::$decoded = [];

        $this->open(new Memory());
    }

    private function open(Adapter $adapter): void
    {
        $this->adapter = $adapter;
        $this->store = new StoredValueCache();
        $this->database = $this->handle();
        $this->database->create();

        $permissions = [Permission::read(Role::any()), Permission::create(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
        $this->database->createCollection(Collection::create('parents', attributes: [
            Attribute::string('name'),
            Attribute::string('secret', 1024, filters: ['encrypt']),
            Attribute::string('settings', 1024, filters: ['json', 'encrypt']),
            Attribute::string('codes', 1024, array: true, filters: ['encrypt']),
            Attribute::string('children', 1024, filters: ['children']),
            Attribute::string('data', 4096, filters: ['json']),
        ], permissions: $permissions));
        $this->database->createCollection(Collection::create('children', attributes: [
            Attribute::string('parent'),
            Attribute::string('token', 1024, filters: ['encrypt']),
        ], permissions: $permissions));
        $this->database->createCollection(Collection::create('teams', attributes: [
            Attribute::string('name'),
            Attribute::string('children', 1024, filters: ['children']),
        ], permissions: $permissions));
        $this->database->createCollection(Collection::create('plain', attributes: [
            Attribute::string('name'),
        ], permissions: $permissions));

        $this->database->createDocument('parents', new Document([
            '$id' => 'p1',
            'name' => 'visible',
            'secret' => 'own-value',
            'settings' => ['host' => 'json-value'],
            'codes' => ['code-one', 'code-two'],
        ]));
        foreach (['c1' => 'child-one', 'c2' => 'child-two'] as $id => $token) {
            $this->database->createDocument('children', new Document(['$id' => $id, 'parent' => 'p1', 'token' => $token]));
        }
        $this->database->createDocument('teams', new Document(['$id' => 'p1', 'name' => 'team']));
        $this->database->createDocument('teams', new Document(['$id' => 'p2', 'name' => 'childless']));
        $this->database->createDocument('plain', new Document(['$id' => 'x', 'name' => 'plain-value']));
        $this->store->clear();
    }

    #[\Override]
    protected function tearDown(): void
    {
        FilterRegistry::restore($this->filters, $this->defaultsRegistered);
    }

    private function handle(): Database
    {
        $database = new Database($this->adapter, new Cache($this->store));
        $database->setDatabase('utopiaTests')->setNamespace('stored');

        return $database;
    }

    /**
     * The only entry of a document.
     *
     * @return array<mixed>
     */
    private function entry(string $collection, string $id): array
    {
        $fields = $this->store->fields(':'.$collection.':'.$id);
        self::assertCount(1, $fields);

        return $this->store->entry(':'.$collection.':'.$id, $fields[0]);
    }

    private function json(string $collection, string $id): string
    {
        return \json_encode($this->entry($collection, $id), JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
    }

    /**
     * @param  array<mixed>  $entry
     */
    private function replaceEntry(string $collection, string $id, array $entry): void
    {
        [$field] = $this->store->fields(':'.$collection.':'.$id);
        $this->store->save(\strtolower($this->database->getCacheKeys($collection, $id)[1]), $entry, $field);
    }

    /**
     * @param  array<string, list<string>>  $rows
     */
    private function removeRows(array $rows): void
    {
        foreach ($rows as $name => $ids) {
            $collection = $this->database->getCollection($name);
            foreach ($ids as $id) {
                $this->adapter->deleteDocument($collection, $id);
            }
        }
    }

    /**
     * @param  Closure(Database): mixed  $result
     */
    private function embed(Closure $result): void
    {
        Database::addFilter(
            'children',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): mixed => $database->getAuthorization()->skip(static fn (): mixed => $result($database)),
        );
        $this->store->clear();
    }

    private function addGroups(): void
    {
        Database::addFilter(
            'teams',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): array => $database->getAuthorization()->skip(
                fn (): array => $database->find('teams', [Query::equal('$id', ['p1'])])
            ),
        );
        $this->database->createCollection(Collection::create('groups', attributes: [
            Attribute::string('teams', 1024, filters: ['teams']),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())]));
        $this->database->createDocument('groups', new Document(['$id' => 'g1']));
        $this->store->clear();
    }

    /**
     * @return array<mixed>
     */
    private static function tokens(Document $document): array
    {
        $children = $document->getAttribute('children');
        self::assertIsArray($children);

        return \array_map(static fn (mixed $child): mixed => $child instanceof Document ? $child->getAttribute('token') : null, $children);
    }

    /**
     * @return array<string>
     */
    private static function decoded(): array
    {
        return self::$decoded;
    }

    /**
     * @return array<mixed>
     */
    private static function values(Document $document): array
    {
        $children = $document->getAttribute('children');
        self::assertIsArray($children);

        return [
            $document->getAttribute('name'),
            $document->getAttribute('secret'),
            $document->getAttribute('settings'),
            $document->getAttribute('codes'),
            \array_map(static fn (mixed $child): mixed => $child instanceof Document ? $child->getAttribute('token') : null, $children),
        ];
    }

    public function testAnEntryHoldsStoredValuesOfTheDocumentAndTheOnesItEmbeds(): void
    {
        $this->database->getDocument('parents', 'p1');

        $entry = $this->json('parents', 'p1');
        foreach (['own-value', 'json-value', 'code-one', 'code-two', 'child-one', 'child-two'] as $value) {
            $this->assertStringNotContainsString($value, $entry);
            if ($value !== 'json-value') {
                $this->assertStringContainsString(\base64_encode($value), $entry);
            }
        }
        $this->assertStringContainsString('visible', $entry);
    }

    /**
     * Other implementations read and write the same entries.
     */
    public function testWhereStoredValuesAreListed(): void
    {
        $this->database->getDocument('parents', 'p1');
        $this->database->getDocument('plain', 'x');

        $entry = $this->entry('parents', 'p1');
        $this->assertSame(['epoch', 'field', 'document', 'encrypted'], \array_keys($entry));
        $this->assertSame(
            '[{"path":[],"attributes":{"secret":{"filters":["encrypt"],"array":false},"settings":{"filters":["json","encrypt"],"array":false},"codes":{"filters":["encrypt"],"array":true}}},'
            .'{"path":["children",0],"attributes":{"token":{"filters":["encrypt"],"array":false}}},'
            .'{"path":["children",1],"attributes":{"token":{"filters":["encrypt"],"array":false}}}]',
            \json_encode($entry['encrypted']),
        );
        $this->assertSame([], $this->entry('plain', 'x')['encrypted']);
    }

    public function testACachedReadAnswersAsTheReadThatFilledIt(): void
    {
        $expected = ['visible', 'own-value', ['host' => 'json-value'], ['code-one', 'code-two'], ['child-one', 'child-two']];
        self::$decoded = [];
        $order = ['parents.secret@p1', 'parents.settings@p1', 'parents.codes@p1', 'parents.codes@p1', 'children.token@c1', 'children.token@c2'];
        $filled = $this->database->getDocument('parents', 'p1');
        $this->assertSame($expected, self::values($filled));
        $this->assertSame($order, self::decoded());

        // Gone from the database: only the cache can answer.
        $this->removeRows(['parents' => ['p1'], 'children' => ['c1', 'c2']]);
        self::$decoded = [];
        $hit = $this->handle()->getDocument('parents', 'p1');

        $this->assertSame($expected, self::values($hit));
        $this->assertSame($order, self::decoded());
        $this->assertSame(\json_encode($filled), \json_encode($hit));
    }

    public function testACachedReadWithoutPermissionDecodesNothing(): void
    {
        $this->database->getDocument('parents', 'p1');
        $this->database->getAuthorization()->cleanRoles();
        self::$decoded = [];

        $this->assertTrue($this->database->getDocument('parents', 'p1')->isEmpty());
        $this->assertSame([], self::$decoded);
    }

    public function testSelectionsAreCachedAsStored(): void
    {
        $queries = [Query::select(['secret'])];
        foreach (['fill', 'hit'] as $read) {
            $document = $this->database->getDocument('parents', 'p1', $queries);
            $this->assertSame('own-value', $document->getAttribute('secret'), $read);
            $this->assertFalse($document->offsetExists('codes'), $read);
        }
        $this->assertStringContainsString(\base64_encode('own-value'), $this->json('parents', 'p1'));
        $this->assertStringNotContainsString('own-value', $this->json('parents', 'p1'));
    }

    public function testAReadThatSkipsTheFilterIsCachedApart(): void
    {
        $this->database->getDocument('parents', 'p1');

        foreach (['fill', 'hit'] as $read) {
            $secret = $this->database->skipFilters(fn (): mixed => $this->database->getDocument('parents', 'p1')->getAttribute('secret'), ['encrypt']);
            $this->assertSame('wrapped('.\base64_encode('own-value').')', $secret, $read);
            $this->assertSame('own-value', $this->database->getDocument('parents', 'p1')->getAttribute('secret'), $read);
        }
    }

    /**
     * What a filter may give of the rows it reads, and the token of the first.
     *
     * @return array<string, array{Closure(Database): mixed, Closure(mixed): mixed}>
     */
    public static function shapes(): array
    {
        $token = static fn (mixed $child): mixed => \is_array($child) || $child instanceof Document ? $child['token'] : null;
        $first = static fn (mixed $value): mixed => \is_array($value) ? $token($value[0]) : null;

        return [
            'one document' => [static fn (Database $database): Document => $database->findOne('children'), $token],
            'a document read by id' => [static fn (Database $database): Document => $database->getDocument('children', 'c1'), $token],
            'array copies' => [static fn (Database $database): array => \array_map(static fn (Document $child): array => $child->getArrayCopy(), $database->find('children')), $first],
            'documents built anew' => [static fn (Database $database): array => \array_map(static fn (Document $child): Document => new Document($child->getArrayCopy()), $database->find('children')), $first],
            'deeper than a cached copy is rebuilt' => [
                static fn (Database $database): array => [['nested' => ['rows' => $database->find('children')]]],
                static fn (mixed $value): mixed => \is_array($value) && \is_array($value[0]) && \is_array($value[0]['nested']) ? $first($value[0]['nested']['rows']) : null,
            ],
            'the same document twice' => [
                static function (Database $database): array {
                    $child = $database->findOne('children');

                    return [$child, $child];
                },
                static fn (mixed $value): mixed => \is_array($value) && $token($value[0]) === $token($value[1]) ? $token($value[0]) : null,
            ],
        ];
    }

    /**
     * @param  Closure(Database): mixed  $embed
     * @param  Closure(mixed): mixed  $token
     */
    #[DataProvider('shapes')]
    public function testWhatAFilterGivesIsCachedAsStored(Closure $embed, Closure $token): void
    {
        $this->embed($embed);

        foreach (['fill', 'hit', 'hit again'] as $read) {
            $this->assertSame('child-one', $token($this->database->getDocument('teams', 'p1')->getAttribute('children')), $read);
        }
        $this->assertStringNotContainsString('child-one', $this->json('teams', 'p1'));
        $this->assertStringContainsString(\base64_encode('child-one'), $this->json('teams', 'p1'));
    }

    public function testValuesEmbeddedThroughAnotherDocumentAreCachedAsStored(): void
    {
        $this->addGroups();
        // The nested read of a warm child is a hit.
        $this->embed(static fn (Database $database): array => [$database->getDocument('children', 'c1'), $database->getDocument('children', 'c2')]);
        $this->database->getDocument('children', 'c1');

        foreach (['fill', 'hit'] as $read) {
            $teams = $this->database->getDocument('groups', 'g1')->getAttribute('teams');
            $this->assertIsArray($teams);
            $this->assertInstanceOf(Document::class, $teams[0], $read);
            $this->assertSame(['child-one', 'child-two'], self::tokens($teams[0]), $read);
        }

        $entry = $this->json('groups', 'g1');
        $this->assertStringNotContainsString('child-one', $entry);
        $this->assertStringContainsString('"path":["teams",0,"children",1]', $entry);
    }

    public function testAnEmbeddedDocumentReadThroughTheCacheIsCachedAsStored(): void
    {
        $this->addGroups();
        Database::addFilter(
            'teams',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): Document => $database->getDocument('teams', 'p1'),
        );
        $warm = $this->database->getDocument('teams', 'p1');

        foreach (['fill', 'hit'] as $read) {
            $team = $this->database->getDocument('groups', 'g1')->getAttribute('teams');
            $this->assertInstanceOf(Document::class, $team);
            $this->assertSame(self::tokens($warm), self::tokens($team), $read);
        }
        $this->assertStringNotContainsString('child-one', $this->json('groups', 'g1'));
        $this->assertStringNotContainsString('child-one', $this->json('teams', 'p1'));
    }

    public function testReadsOutsideAFilterAreDecoded(): void
    {
        $this->assertSame('child-one', $this->database->getDocument('children', 'c1')->getAttribute('token'));
        $this->assertSame(['child-one', 'child-two'], self::tokens($this->database->find('teams', [Query::equal('$id', ['p1'])])[0]));

        Database::addFilter('children', static fn (mixed $value): null => null, static fn (): never => throw new RuntimeException('failed'));
        try {
            $this->database->getDocument('teams', 'p2');
            $this->fail('The filter must throw');
        } catch (RuntimeException) {
        }

        $this->assertSame(['child-one', 'child-two'], \array_map(static fn (Document $child): mixed => $child->getAttribute('token'), $this->database->find('children')));
    }

    public function testReadsInAnotherCoroutineAreDecoded(): void
    {
        if (! \extension_loaded('swoole')) {
            $this->markTestSkipped('Swoole is not loaded');
        }

        $sibling = null;
        $read = null;
        $this->embed(static function (Database $database): array {
            Coroutine::sleep(0.02);

            return $database->find('children');
        });
        run(function () use (&$sibling, &$read): void {
            Coroutine::create(function () use (&$read): void {
                $read = self::tokens($this->database->getDocument('teams', 'p1'));
            });
            Coroutine::create(function () use (&$sibling): void {
                Coroutine::sleep(0.005);
                $sibling = $this->database->getDocument('children', 'c1')->getAttribute('token');
            });
        });

        $this->assertSame('child-one', $sibling);
        $this->assertSame(['child-one', 'child-two'], $read);
        $this->assertStringNotContainsString('child-one', $this->json('teams', 'p1'));
    }

    public function testAUsersDataIsLeftAlone(): void
    {
        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $data = [
            'same row' => ['$id' => 'c1', '$collection' => 'children', 'token' => $row->getAttribute('token')],
            'another row' => ['$id' => 'c7', '$collection' => 'children', 'token' => 'wrapped('.\base64_encode('theirs').')'],
            'unknown' => ['$id' => 'c1', '$collection' => 'elsewhere', 'token' => 'wrapped(dGhlaXJz)'],
        ];
        $this->database->updateDocument('parents', 'p1', new Document(['data' => $data]));
        self::$decoded = [];

        foreach (['fill', 'hit'] as $read) {
            $document = $this->database->getDocument('parents', 'p1');
            $this->assertSame(\json_encode($data), \json_encode($document->getAttribute('data')), $read);
            $this->assertSame(['child-one', 'child-two'], self::tokens($document), $read);
        }
        $this->assertCount(12, self::decoded());
    }

    public function testAUsersDataInAnEmbeddedRowIsLeftAlone(): void
    {
        $theirs = ['$id' => 'c7', '$collection' => 'children', 'token' => 'wrapped('.\base64_encode('theirs').')'];
        $this->embed(static fn (Database $database): array => [...$database->find('children'), $theirs, new Document($theirs)]);

        foreach (['fill', 'hit'] as $read) {
            $children = $this->database->getDocument('teams', 'p1')->getAttribute('children');
            $this->assertIsArray($children);
            $this->assertSame([\json_encode($theirs), \json_encode($theirs)], [\json_encode($children[2]), \json_encode($children[3])], $read);
        }
    }

    /**
     * @return array<string, array{Closure(array<mixed>): mixed}>
     */
    public static function records(): array
    {
        $own = ['path' => [], 'attributes' => ['secret' => ['filters' => ['encrypt'], 'array' => false], 'settings' => ['filters' => ['json', 'encrypt'], 'array' => false], 'codes' => ['filters' => ['encrypt'], 'array' => true]]];

        return [
            'missing' => [static fn (): null => null],
            'not a list' => [static fn (): string => 'children'],
            'empty' => [static fn (): array => []],
            'without an attribute of its own' => [static fn (): array => [['path' => [], 'attributes' => ['secret' => $own['attributes']['secret']]]]],
            'a place that is not one' => [static fn (array $places): array => [...$places, 'children']],
            'a place without attributes' => [static fn (array $places): array => [...$places, ['path' => ['children']]]],
            'a document it does not hold' => [static fn (array $places): array => [...$places, ['path' => ['children', 2], 'attributes' => ['token' => ['filters' => ['encrypt'], 'array' => false]]]]],
            'an attribute it does not hold' => [static fn (): array => [$own, ['path' => ['children', 0], 'attributes' => ['other' => ['filters' => ['encrypt'], 'array' => false]]]]],
            'filters that are not names' => [static fn (): array => [$own, ['path' => ['children', 0], 'attributes' => ['token' => ['filters' => ['encrypt', 1], 'array' => false]]]]],
            'a filter that is not known' => [static fn (): array => [$own, ['path' => ['children', 0], 'attributes' => ['token' => ['filters' => ['encrypt', 'unknown'], 'array' => false]]]]],
            'other filters' => [static fn (): array => [$own, ['path' => ['children', 0], 'attributes' => ['token' => ['filters' => ['json'], 'array' => false]]]]],
            'a place twice' => [static fn (array $places): array => [...$places, ...$places]],
        ];
    }

    /**
     * @param  Closure(array<mixed>): mixed  $change
     */
    #[DataProvider('records')]
    public function testAnEntryThatDoesNotSayWhereItsStoredValuesAreIsAMiss(Closure $change): void
    {
        $expected = self::values($this->database->getDocument('parents', 'p1'));
        $entry = $this->entry('parents', 'p1');
        $places = $entry['encrypted'];
        $this->assertIsArray($places);
        $document = $entry['document'];
        $this->assertIsArray($document);

        $changed = $change($places);
        $this->replaceEntry('parents', 'p1', [...\array_diff_key($entry, ['encrypted' => true]), 'document' => [...$document, 'name' => 'planted'], ...($changed === null ? [] : ['encrypted' => $changed])]);

        $this->assertSame($expected, self::values($this->database->getDocument('parents', 'p1')));
        $this->assertSame($entry, $this->entry('parents', 'p1'));
    }

    public function testEachVersionReadsItsOwnFieldAndAWriteRemovesBoth(): void
    {
        foreach (['parents' => 'p1', 'plain' => 'x'] as $name => $id) {
            $this->database->getDocument($name, $id);
            [, $key, $hashKey] = $this->database->getCacheKeys($name, $id);
            $older = \md5($hashKey);
            $this->assertNotSame([$older], $this->store->fields(':'.$name.':'.$id));

            $this->store->save(\strtolower($key), [...$this->entry($name, $id), 'field' => $older, 'document' => ['$id' => $id, 'name' => 'older']], $older);
            $this->assertCount(2, $this->store->fields(':'.$name.':'.$id));
            $this->assertNotSame('older', $this->handle()->getDocument($name, $id)->getAttribute('name'));

            $this->database->updateDocument($name, $id, new Document(['name' => 'changed']));
            $this->assertSame([], $this->store->fields(':'.$name.':'.$id));
            $this->assertSame('changed', $this->database->getDocument($name, $id)->getAttribute('name'));
        }
    }

    public function testAnEmbeddedValueTheFilterChangedIsNotDecoded(): void
    {
        $this->embed(static fn (Database $database): array => \array_map(static fn (Document $child): Document => $child->setAttribute('token', 'replaced'), $database->find('children')));

        foreach (['fill', 'hit'] as $read) {
            $this->assertSame(['replaced', 'replaced'], self::tokens($this->database->getDocument('teams', 'p1')), $read);
        }
    }

    public function testAFilterThatWritesKeepsTheStoredValues(): void
    {
        $this->embed(static function (Database $database): array {
            $database->updateDocument('children', 'c1', new Document(['parent' => 'moved']));

            return [$database->getDocument('children', 'c1')];
        });

        $this->assertSame(['child-one'], self::tokens($this->database->getDocument('teams', 'p1')));
        $this->assertSame([], $this->store->fields(':teams:p1'));
        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $this->assertSame('wrapped('.\base64_encode('child-one').')', $row->getAttribute('token'));
    }

    /**
     * @return array<string, array{Closure(Database, Document): mixed}>
     */
    public static function writes(): array
    {
        return [
            'an update' => [static fn (Database $database, Document $child): Document => $database->updateDocument('children', 'c1', $child)],
            'an update of a copy' => [static fn (Database $database, Document $child): Document => $database->updateDocument('children', 'c1', new Document($child->getArrayCopy()))],
            'an update in a transaction' => [static fn (Database $database, Document $child): mixed => $database->withTransaction(static fn (): Document => $database->updateDocument('children', 'c1', $child))],
            'a bulk update' => [static fn (Database $database, Document $child): int => $database->updateDocuments('children', new Document(['parent' => 'moved', 'token' => $child->getAttribute('token')]), [Query::equal('$id', ['c1'])])],
            'an upsert' => [static fn (Database $database, Document $child): Document => $database->upsertDocument('children', $child)],
        ];
    }

    /**
     * @param  Closure(Database, Document): mixed  $write
     */
    #[DataProvider('writes')]
    public function testAFilterWritesBackWhatItRead(Closure $write): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        $this->embed(static function (Database $database) use ($write): array {
            $child = $database->getDocument('children', 'c1');
            $write($database, $child->setAttribute('parent', 'moved'));

            return [$database->getDocument('children', 'c1')];
        });

        $this->assertSame(['child-one'], self::tokens($this->database->getDocument('teams', 'p1')));
        $this->assertSame([], $this->store->fields(':teams:p1'));
        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $this->assertSame('moved', $row->getAttribute('parent'));
        $this->assertSame('wrapped('.\base64_encode('child-one').')', $row->getAttribute('token'));
    }

    public function testAFilterWritesWhatItReadToAnotherDocument(): void
    {
        $written = false;
        $this->embed(static function (Database $database) use (&$written): array {
            // The document it creates has the filter too.
            if (! $written) {
                $written = true;
                $token = $database->getDocument('children', 'c1')->getAttribute('token');
                $database->createDocument('parents', new Document(['$id' => 'copy', 'secret' => $token, 'codes' => ['new', $token]]));
            }

            return [];
        });

        $this->database->getDocument('teams', 'p1');
        $row = $this->adapter->getDocument($this->database->getCollection('parents'), 'copy');
        $wrapped = 'wrapped('.\base64_encode('child-one').')';
        $this->assertSame($wrapped, $row->getAttribute('secret'));
        $this->assertStringContainsString($wrapped, (string) \json_encode($row->getAttribute('codes'), JSON_UNESCAPED_SLASHES));
    }

    public function testAnEqualStoredValueIsDecodedAsWhereItIsWritten(): void
    {
        Database::addFilter('encrypt', static fn (mixed $value): string => 'same', static fn (mixed $value, Document $document): string => 'of '.$document->getId());
        foreach (['c1', 'c2'] as $id) {
            $this->database->updateDocument('children', $id, new Document(['token' => 'new']));
        }

        $written = [];
        $failure = '';
        $this->embed(static function (Database $database) use (&$written, &$failure): array {
            $database->find('children');
            Database::addFilter('encrypt', static function (mixed $value) use (&$written): mixed {
                $written[] = $value;

                return $value;
            }, static fn (mixed $value, Document $document): string => 'of '.$document->getId());
            $database->updateDocument('children', 'c2', new Document(['$id' => 'c2', 'parent' => 'moved', 'token' => 'same']));
            $database->updateDocument('children', 'c2', new Document(['parent' => 'moved again', 'token' => 'same']));
            try {
                $database->createDocument('parents', new Document(['$id' => 'copy', 'secret' => 'same']));
            } catch (DatabaseException $exception) {
                $failure = $exception->getMessage();
            }

            return [];
        });
        $this->database->getDocument('teams', 'p1');

        $this->assertSame(['of c2', 'of c2'], $written);
        $this->assertStringContainsString('decode it differently', $failure);
        $this->assertTrue($this->database->getDocument('parents', 'copy')->isEmpty());
    }

    /**
     * @param  Closure(Database, Document): mixed  $write
     */
    #[DataProvider('writes')]
    public function testAValueThatIsStoredByAnotherDocumentIsDecodedOnce(Closure $write): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        Database::addFilter(
            'encrypt',
            static fn (mixed $value): string => 'E:'.(\is_string($value) ? $value : ''),
            static fn (mixed $value): mixed => \is_string($value) && \str_starts_with($value, 'E:') ? \substr($value, 2) : $value,
        );
        // What `c1` holds decoded is what `c2` holds as stored.
        $this->database->updateDocument('children', 'c1', new Document(['token' => 'E:value']));
        $this->database->updateDocument('children', 'c2', new Document(['token' => 'value']));

        $this->embed(static function (Database $database) use ($write): array {
            $database->getDocument('children', 'c2');
            $write($database, $database->getDocument('children', 'c1')->setAttribute('parent', 'moved'));

            return [];
        });
        $this->database->getDocument('teams', 'p1');

        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $this->assertSame('moved', $row->getAttribute('parent'));
        $this->assertSame('E:E:value', $row->getAttribute('token'));
    }

    /**
     * @return array<string, array{Closure(Database, callable(Document): void): mixed}>
     */
    public static function partialWrites(): array
    {
        return [
            'a bulk update' => [static fn (Database $database, callable $onNext): int => $database->updateDocuments('children', new Document(['parent' => 'moved']), [Query::equal('$id', ['c1'])], onNext: $onNext)],
            'an upsert' => [static fn (Database $database, callable $onNext): int => $database->upsertDocuments('children', [new Document(['$id' => 'c1', 'parent' => 'moved'])], onNext: $onNext)],
            'an upsert in batches' => [static fn (Database $database, callable $onNext): int => $database->upsertDocuments('children', [new Document(['$id' => 'c1', 'parent' => 'moved']), new Document(['$id' => 'c3', 'parent' => 'moved'])], 1, $onNext)],
        ];
    }

    /**
     * @param  Closure(Database, callable(Document): void): mixed  $write
     */
    #[DataProvider('partialWrites')]
    public function testAWriteInAFilterThatLeavesAnEncryptedValueOutKeepsIt(Closure $write): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        $this->embed(static function (Database $database) use ($write): array {
            $given = [];
            $write($database, static function (Document $document) use (&$given): void {
                if ($document->getId() === 'c1') {
                    $given[] = $document;
                }
            });

            return $given;
        });

        $this->assertSame(['child-one'], self::tokens($this->database->getDocument('teams', 'p1')));
        $this->assertSame([], $this->store->fields(':teams:p1'));
        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $this->assertSame('moved', $row->getAttribute('parent'));
        $this->assertSame('wrapped('.\base64_encode('child-one').')', $row->getAttribute('token'));
    }

    public function testADocumentThatEmbedsItselfIsDecoded(): void
    {
        Database::addFilter('children', static fn (mixed $value): null => null, static fn (mixed $value, Document $document): Document => $document);

        [$document] = $this->database->find('parents');
        $this->assertSame($document, $document->getAttribute('children'));
        $this->assertSame('own-value', $document->getAttribute('secret'));
    }

    public function testAReadDoesNotTakeAnArrayForADocument(): void
    {
        $theirs = ['$collection' => 'external', '$permissions' => [7]];
        $this->embed(static fn (): array => $theirs);

        [$document] = $this->database->find('parents');
        $this->assertSame($theirs, $document->getAttribute('children'));
        $this->assertSame('own-value', $document->getAttribute('secret'));
    }

    public function testAWriteBackDoesNotTakeAnArrayForADocument(): void
    {
        $theirs = ['$collection' => 'external', '$permissions' => [7]];
        $given = [];
        $reading = false;
        $this->embed(static function (Database $database) use ($theirs, &$given, &$reading): array {
            // The document it reads has the filter too.
            if ($reading) {
                return $theirs;
            }
            $reading = true;
            Database::addFilter('encrypt', static fn (mixed $value): mixed => $value, static function (mixed $value, Document $document) use (&$given): mixed {
                $given[] = $document->getAttribute('children');

                return $value;
            });
            [$parent] = $database->find('parents');
            $database->createDocument('children', new Document(['$id' => 'c3', 'token' => $parent->getAttribute('secret')]));

            return [];
        });

        $this->database->getDocument('teams', 'p1');
        $this->assertContains($theirs, $given);
        $this->assertFalse($this->database->getDocument('children', 'c3')->isEmpty());
    }

    public function testAWriteInAnEncodeFilterWritesBackWhatWasRead(): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        $this->embed(static function (Database $database): array {
            $token = $database->getDocument('children', 'c1')->getAttribute('token');
            $written = false;
            Database::addFilter('encrypt', static function (mixed $value) use ($database, $token, &$written): string {
                if (! $written) {
                    $written = true;
                    $database->updateDocument('children', 'c1', new Document(['parent' => 'moved', 'token' => $token]));
                }

                return 'wrapped('.\base64_encode(\is_string($value) ? $value : '').')';
            }, static fn (mixed $value): mixed => \is_string($value) ? \base64_decode(\substr($value, 8, -1)) : $value);
            $database->updateDocument('children', 'c2', new Document(['token' => 'new']));

            return [];
        });
        $this->database->getDocument('teams', 'p1');

        $row = $this->adapter->getDocument($this->database->getCollection('children'), 'c1');
        $this->assertSame('moved', $row->getAttribute('parent'));
        $this->assertSame('wrapped('.\base64_encode('child-one').')', $row->getAttribute('token'));
    }

    public function testAValueIsDecodedAsItsDocumentWasRead(): void
    {
        $this->database->setDocumentType('children', MappedDocument::class);
        $secret = null;
        $this->embed(static function (Database $database) use (&$secret): array {
            // The document it creates has the filter too.
            if ($secret !== null) {
                return [];
            }
            Database::addFilter('encrypt', static function (mixed $value) use (&$secret): mixed {
                $secret ??= $value;

                return $value;
            }, static fn (mixed $value, Document $document): string => $document::class.' '.$document->getId().' '.($document instanceof MappedDocument ? $document->builtAs : ''));
            $child = $database->getDocument('children', 'c1');
            $token = $child->getAttribute('token');
            $child->setAttribute('$id', 'renamed');
            $database->createDocument('parents', new Document(['$id' => 'copy', 'secret' => $token]));

            return [];
        });
        $this->database->getDocument('teams', 'p1');

        $this->assertSame(MappedDocument::class.' c1 c1', $secret);
    }

    public function testAFilterThatWritesNothingNewDoesNotUpdate(): void
    {
        $before = $this->database->getDocument('children', 'c1')->getUpdatedAt();
        $this->embed(static fn (Database $database): Document => $database->updateDocument('children', 'c1', $database->getDocument('children', 'c1')));

        $this->database->getDocument('teams', 'p1');
        $this->assertSame($before, $this->database->getDocument('children', 'c1')->getUpdatedAt());
    }

    public function testAValueAnotherFilterReplacedIsKeptAndNotCached(): void
    {
        Database::addFilter('children', static fn (mixed $value): null => null, static function (mixed $value, Document $document): null {
            $document->setAttribute('secret', 'replaced');

            return null;
        });
        $this->store->clear();

        foreach (['read', 'read again'] as $read) {
            $this->assertSame('replaced', $this->database->getDocument('parents', 'p1')->getAttribute('secret'), $read);
        }
        $this->assertSame([], $this->store->fields(':parents:p1'));
    }

    public function testAnEncryptFilterIsToldTheCollection(): void
    {
        Database::addFilter('encrypt', static fn (mixed $value): mixed => $value, static fn (mixed $value, Document $document, Database $database, string $attribute, string $collection): string => $collection.'.'.$attribute);

        $decoded = $this->database->decode($this->database->getCollection('children'), new Document(['$id' => 'c1', 'token' => 'stored']));
        $this->assertSame('children.token', $decoded->getAttribute('token'));
    }

    public function testAJoinedValueInAFilterIsNotCached(): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        $this->embed(static fn (Database $database): array => $database->find('plain', [
            Query::join('children', 'child', [Query::on('name', 'child.parent')]),
            Query::select(['$id', 'child.token']),
        ]));
        $this->database->createDocument('plain', new Document(['$id' => 'y', 'name' => 'p1']));

        $rows = $this->database->getDocument('teams', 'p1')->getAttribute('children');
        $this->assertIsArray($rows);
        $this->assertInstanceOf(Document::class, $rows[0]);
        $this->assertSame('child-one', $rows[0]->getAttribute('child.token'));
        $this->assertSame([], $this->store->fields(':teams:p1'));
    }

    public function testAMappedTypeIsCachedAsStored(): void
    {
        $this->database->setDocumentType('teams', MappedDocument::class);
        $this->database->setDocumentType('children', MappedDocument::class);

        foreach (['fill', 'hit'] as $read) {
            $document = $this->database->getDocument('teams', 'p1');
            $this->assertInstanceOf(MappedDocument::class, $document);
            $this->assertSame(['child-one', 'child-two'], self::tokens($document), $read);
        }
        $this->assertStringNotContainsString('child-one', $this->json('teams', 'p1'));
    }

    public function testAValueDecodedFromNullIsDecodedAgain(): void
    {
        Database::addFilter('encrypt', static fn (mixed $value): mixed => $value, static fn (mixed $value): mixed => $value ?? 'default '.\count(self::$decoded));
        $this->database->createDocument('parents', new Document(['$id' => 'p3']));

        self::$decoded = [];

        $this->assertSame('default 0', $this->database->getDocument('parents', 'p3')->getAttribute('secret'));
        $this->replaceEntry('parents', 'p3', [...$this->entry('parents', 'p3'), 'encrypted' => []]);
        $this->assertSame('default 0', $this->database->getDocument('parents', 'p3')->getAttribute('secret'));
        self::$decoded[] = 'changed';
        $this->assertSame('default 1', $this->database->getDocument('parents', 'p3')->getAttribute('secret'));
    }

    public function testACallerOwnedCacheHoldsNoEncryptedValue(): void
    {
        foreach (['parents', 'teams'] as $name) {
            $this->database->withCache($name, fn (): Document => $this->database->getDocument($name, 'p1'));
            $this->database->withCache($name.'-list', fn (): array => $this->database->find($name));
            $this->assertSame('', $this->store->all($name.'#'), $name);
            $this->assertSame('', $this->store->all($name.'-list#'), $name);
        }

        $this->database->withCache('token', fn (): mixed => $this->database->getDocument('children', 'c1')->getAttribute('token'));
        $this->assertSame('', $this->store->all('token#'));

        $this->database->withCache('plain', fn (): Document => $this->database->getDocument('plain', 'x'));
        $this->assertStringContainsString('plain-value', $this->store->all('plain#'));
    }

    public function testACallerOwnedCacheHoldsNoEncryptedValueReadThroughAnotherHandle(): void
    {
        $other = $this->handle();
        foreach (['parents', 'teams'] as $name) {
            $this->database->withCache($name, static fn (): Document => $other->getDocument($name, 'p1'));
            $this->assertSame('', $this->store->all($name.'#'), $name);
        }
    }

    public function testCallerOwnedCachesOfOtherCoroutinesAreApart(): void
    {
        if (! \extension_loaded('swoole')) {
            $this->markTestSkipped('Swoole is not loaded');
        }

        // Each through a handle of its own. `early` decodes while `plain` is open, `late` once `plain` has ended.
        $read = function (string $key, string $collection, string $id, float $before, float $after): void {
            $this->handle()->withCache($key, function () use ($collection, $id, $before, $after): Document {
                Coroutine::sleep($before);
                $document = $this->handle()->getDocument($collection, $id);
                Coroutine::sleep($after);

                return $document;
            });
        };
        run(static function () use ($read): void {
            Coroutine::create($read, 'late', 'children', 'c1', 0.12, 0.001);
            Coroutine::create($read, 'plain', 'plain', 'x', 0.001, 0.06);
            Coroutine::create($read, 'early', 'children', 'c2', 0.03, 0.06);
        });

        $this->assertStringContainsString('plain-value', $this->store->all('plain#'));
        $this->assertSame('', $this->store->all('early#'));
        $this->assertSame('', $this->store->all('late#'));
    }

    public function testACallerOwnedCacheHoldsNoEncryptedValueReadInAChildCoroutine(): void
    {
        if (! \extension_loaded('swoole')) {
            $this->markTestSkipped('Swoole is not loaded');
        }

        $token = null;
        run(function () use (&$token): void {
            $token = $this->database->withCache('child', function (): mixed {
                $results = new Channel(1);
                Coroutine::create(function () use ($results): void {
                    $results->push($this->handle()->getDocument('children', 'c1')->getAttribute('token'));
                });

                return $results->pop();
            });
        });

        $this->assertSame('child-one', $token);
        $this->assertSame('', $this->store->all('child#'));
    }

    public function testACallerOwnedCacheIsNotUsedInsideAFilter(): void
    {
        $this->embed(static fn (Database $database): array => $database->withCache('rows', static fn (): array => $database->find('children')));

        foreach (['teams', 'parents'] as $name) {
            $this->assertSame(['child-one', 'child-two'], self::tokens($this->database->getDocument($name, 'p1')), $name);
        }
        $this->assertSame('', $this->store->all('rows#'));
    }

    public function testACallerOwnedCacheOfAnotherVersionIsNotServed(): void
    {
        $this->store->save('own#epoch', 'older', '');
        $this->store->save('own#older:', ['value' => [['$id' => 'x', 'child.token' => 'older-value']]], '');

        self::$decoded = [];
        $this->database->withCache('own', static function (): string {
            self::$decoded[] = 'read again';

            return 'fresh';
        });
        $this->assertSame(['read again'], self::decoded());
    }

    public function testACallerOwnedCacheHoldsNoJoinedEncryptedValue(): void
    {
        $this->open(new SQLite(new PDO('sqlite::memory:')));
        $this->database->createDocument('plain', new Document(['$id' => 'y', 'name' => 'p1']));

        foreach (['parent' => true, 'token' => false] as $attribute => $cached) {
            $read = fn (): array => $this->database->withCache('joined-'.$attribute, fn (): array => $this->database->find('plain', [
                Query::join('children', 'child', [Query::on('name', 'child.parent')]),
                Query::select(['$id', 'child.'.$attribute]),
            ]));
            $this->assertCount(2, $this->database->withCache('outer-'.$attribute, $read));
            $this->assertSame($cached, $this->store->all('joined-'.$attribute.'#') !== '', $attribute);
            $this->assertSame($cached, $this->store->all('outer-'.$attribute.'#') !== '', $attribute);
        }
    }

    public function testAValueThatCannotBeDecodedIsKeptByAnUpdate(): void
    {
        $collection = $this->database->getCollection('parents');
        $row = $this->adapter->getDocument($collection, 'p1');
        $this->adapter->updateDocument($collection, 'p1', $row->setAttribute('secret', 'damaged'), true);

        $this->assertFalse($this->database->getDocument('parents', 'p1')->getAttribute('secret'));
        $cached = $this->database->getDocument('parents', 'p1');
        $this->assertFalse($cached->getAttribute('secret'));
        $this->database->updateDocument('parents', 'p1', $cached->setAttribute('name', 'renamed'));

        $row = $this->adapter->getDocument($collection, 'p1');
        $this->assertSame(['renamed', 'damaged'], [$row->getAttribute('name'), $row->getAttribute('secret')]);
    }
}
