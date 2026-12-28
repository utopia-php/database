<?php

namespace Tests\Unit;

use PHPUnit\Framework\TestCase;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Filter\Caching;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

class StoredValueCacheTest extends TestCase
{
    /** @var array<string, array{encode: callable, decode: callable, signature: string}> */
    private array $filters;

    private bool $defaultsRegistered;

    /** @var array<string, Caching> */
    private array $caching;

    private Memory $adapter;

    private StoredValueCache $store;

    private Database $database;

    /** @var array<string> */
    private static array $decoded = [];

    #[\Override]
    protected function setUp(): void
    {
        $this->filters = FilterRegistry::filters();
        $this->defaultsRegistered = FilterRegistry::defaultsRegistered();
        $this->caching = FilterRegistry::caching();

        Database::addFilter(
            'wrap',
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
        Database::setFilterCaching('wrap', Caching::Stored);
        Database::setFilterCaching('children', Caching::Embedded);
        self::$decoded = [];

        $this->adapter = new Memory();
        $this->store = new StoredValueCache();
        $this->database = $this->handle();
        $this->database->create();

        $permissions = [Permission::read(Role::any()), Permission::create(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
        $this->database->createCollection(Collection::create('parents', attributes: [
            Attribute::string('name'),
            Attribute::string('secret', 1024, filters: ['wrap']),
            Attribute::string('settings', 1024, filters: ['json', 'wrap']),
            Attribute::string('codes', 1024, array: true, filters: ['wrap']),
            Attribute::string('children', 1024, filters: ['children']),
        ], permissions: $permissions));
        $this->database->createCollection(Collection::create('children', attributes: [
            Attribute::string('parent'),
            Attribute::string('token', 1024, filters: ['wrap']),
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
        $this->database->createDocument('plain', new Document(['$id' => 'x', 'name' => 'plain-value']));
        $this->store->clear();
    }

    #[\Override]
    protected function tearDown(): void
    {
        FilterRegistry::restore($this->filters, $this->defaultsRegistered);
        FilterRegistry::restoreCaching($this->caching);
    }

    private function handle(): Database
    {
        $database = new Database($this->adapter, new Cache($this->store));
        $database->setDatabase('utopiaTests')->setNamespace('stored');

        return $database;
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

        $entry = $this->store->entry(':parents:p1', 'encrypted:');
        foreach (['own-value', 'json-value', 'code-one', 'code-two', 'child-one', 'child-two'] as $value) {
            $this->assertStringNotContainsString($value, $entry);
            if ($value !== 'json-value') {
                $this->assertStringContainsString(\base64_encode($value), $entry);
            }
        }
        $this->assertStringContainsString('visible', $entry);
    }

    public function testASingleEmbeddedDocumentIsCachedAsStored(): void
    {
        Database::addFilter(
            'children',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): Document => $database->getAuthorization()->skip(
                fn (): Document => $database->findOne('children', [Query::equal('parent', [$document->getId()])])
            ),
        );

        foreach (['fill', 'hit'] as $read) {
            $child = $this->database->getDocument('parents', 'p1')->getAttribute('children');
            $this->assertInstanceOf(Document::class, $child, $read);
            $this->assertSame('child-one', $child->getAttribute('token'), $read);
        }

        $entry = $this->store->entry(':parents:p1', 'encrypted:');
        $this->assertStringNotContainsString('child-one', $entry);
        $this->assertStringContainsString(\base64_encode('child-one'), $entry);
    }

    /**
     * Other implementations read and write the same entries.
     */
    public function testWhereStoredValuesAreListed(): void
    {
        $this->database->getDocument('parents', 'p1');

        $entry = \json_decode($this->store->entry(':parents:p1', 'encrypted:'), true);
        $entry = \is_array($entry) ? $entry['data'] ?? null : null;
        $this->assertIsArray($entry);
        $this->assertSame(['epoch', 'field', 'document', 'stored'], \array_keys($entry));
        $this->assertSame(
            '[{"path":[],"attributes":{"secret":{"filters":["wrap"],"array":false},"settings":{"filters":["json","wrap"],"array":false},"codes":{"filters":["wrap"],"array":true}}},'
            .'{"path":["children",0],"attributes":{"token":{"filters":["wrap"],"array":false}}},'
            .'{"path":["children",1],"attributes":{"token":{"filters":["wrap"],"array":false}}}]',
            \json_encode($entry['stored']),
        );
    }

    public function testACachedReadAnswersAsTheReadThatFilledIt(): void
    {
        $expected = ['visible', 'own-value', ['host' => 'json-value'], ['code-one', 'code-two'], ['child-one', 'child-two']];
        $this->assertSame($expected, self::values($this->database->getDocument('parents', 'p1')));

        // Gone from the database: only the cache can answer.
        foreach (['parents' => ['p1'], 'children' => ['c1', 'c2']] as $name => $ids) {
            $collection = $this->database->getCollection($name);
            foreach ($ids as $id) {
                $this->adapter->deleteDocument($collection, $id);
            }
        }
        self::$decoded = [];
        $hit = $this->handle()->getDocument('parents', 'p1');

        $this->assertSame($expected, self::values($hit));
        $this->assertSame(
            ['parents.secret@p1', 'parents.settings@p1', 'parents.codes@p1', 'parents.codes@p1', 'children.token@c1', 'children.token@c2'],
            self::$decoded,
        );
        $this->assertSame(\json_encode($hit), \json_encode($this->handle()->getDocument('parents', 'p1')));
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
        $this->assertSame('own-value', $this->database->getDocument('parents', 'p1', $queries)->getAttribute('secret'));
        $this->assertStringContainsString(\base64_encode('own-value'), $this->store->entry(':parents:p1', 'encrypted:'));
        $this->assertStringNotContainsString('own-value', $this->store->entry(':parents:p1', 'encrypted:'));
        $this->assertSame('own-value', $this->database->getDocument('parents', 'p1', $queries)->getAttribute('secret'));
    }

    public function testOtherCollectionsKeepTheirFields(): void
    {
        $this->database->getDocument('plain', 'x');
        $fields = $this->store->fields(':plain:x');

        FilterRegistry::restoreCaching([]);
        $this->store->clear();
        $this->database->getDocument('plain', 'x');

        $this->assertCount(1, $fields);
        $this->assertSame($fields, $this->store->fields(':plain:x'));
        $this->assertStringNotContainsString('stored', $this->store->entry(':plain:x', ''));
    }

    public function testEachVersionReadsItsOwnFieldAndAWriteRemovesBoth(): void
    {
        FilterRegistry::restoreCaching([]);
        $this->handle()->getDocument('parents', 'p1');
        $before = $this->store->fields(':parents:p1');

        FilterRegistry::restoreCaching(['wrap' => Caching::Stored, 'children' => Caching::Embedded]);
        $this->assertSame('own-value', $this->handle()->getDocument('parents', 'p1')->getAttribute('secret'));
        $this->assertSame([...$before, 'encrypted:'.$before[0]], $this->store->fields(':parents:p1'));

        $this->database->updateDocument('parents', 'p1', new Document(['secret' => 'changed']));
        $this->assertSame([], $this->store->fields(':parents:p1'));
        $this->assertSame('changed', $this->database->getDocument('parents', 'p1')->getAttribute('secret'));

        FilterRegistry::restoreCaching([]);
        $this->assertSame('changed', $this->handle()->getDocument('parents', 'p1')->getAttribute('secret'));
    }

    public function testADocumentEmbeddingUndeclaredValuesIsNotCached(): void
    {
        FilterRegistry::restoreCaching(['wrap' => Caching::Stored]);
        $this->database->createCollection(Collection::create('undeclared', attributes: [
            Attribute::string('children', 1024, filters: ['children']),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())]));
        $this->database->createDocument('undeclared', new Document(['$id' => 'p1']));
        $this->store->clear();

        $this->assertSame(['child-one', 'child-two'], self::values($this->database->getDocument('undeclared', 'p1'))[4]);
        $this->assertSame([], $this->store->fields(':undeclared:p1'));
    }

    public function testAFilterReturningOtherThanDecodedDocumentsIsNotCached(): void
    {
        Database::addFilter(
            'children',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): array => [['token' => 'copied-value']],
        );

        $this->database->getDocument('parents', 'p1');

        $this->assertSame([], $this->store->fields(':parents:p1'));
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

    public function testAListKeepsItsFormOutsideTheDocumentCache(): void
    {
        $collection = $this->database->getCollection('parents');
        [$document] = $this->database->find('parents');
        $form = $this->database->toCacheForm($collection, $document);

        $this->assertNotNull($form);
        $this->assertStringNotContainsString('child-one', \json_encode($form) ?: '');
        $this->assertSame('encrypted:', $this->database->getCacheFieldPrefix($collection));
        $this->assertSame('', $this->database->getCacheFieldPrefix($this->database->getCollection('plain')));
        $this->assertSame(self::values($document), self::values($this->database->fromCacheForm('parents', $form['document'], $form['stored'])));
    }

    public function testAChangedValueIsNotCached(): void
    {
        $collection = $this->database->getCollection('parents');
        $document = $this->database->getDocument('parents', 'p1')->setAttribute('secret', 'masked');

        $this->assertNull($this->database->toCacheForm($collection, $document));
    }
}
