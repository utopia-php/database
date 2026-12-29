<?php

namespace Tests\Unit;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Role;

class StoredValueCacheTest extends TestCase
{
    /** @var array<string, array{encode: callable, decode: callable, signature: string}> */
    private array $filters;

    private bool $defaultsRegistered;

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
        FilterRegistry::forgetEmbedding();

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

        $this->adapter = new Memory();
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
        FilterRegistry::forgetEmbedding();
    }

    private function handle(): Database
    {
        $database = new Database($this->adapter, new Cache($this->store));
        $database->setDatabase('utopiaTests')->setNamespace('stored');

        return $database;
    }

    /**
     * The field of a document read whole, without a prefix.
     */
    private function field(string $collection, string $id): string
    {
        return \md5($this->database->getCacheKeys($collection, $id)[2]);
    }

    /**
     * Save a copy as a version that caches every value decoded does.
     *
     * @param  array<string, mixed>  $document
     */
    private function plant(string $collection, string $id, array $document): void
    {
        $this->database->getDocument($collection, $id);
        $field = $this->field($collection, $id);
        $entry = \json_decode($this->store->entry(':'.$collection.':'.$id, '(encrypted:)?'), true);
        $data = \is_array($entry) ? $entry['data'] ?? null : null;
        self::assertIsArray($data);
        unset($data['stored']);
        $key = \strtolower($this->database->getCacheKeys($collection, $id)[1]);
        $this->store->save($key, [...$data, 'field' => $field, 'document' => $document], $field);
        if ($collection !== 'parents') {
            $this->store->purge($key, 'encrypted:'.$field);
        }
        FilterRegistry::forgetEmbedding();
        self::assertContains($field, $this->store->fields(':'.$collection.':'.$id));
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
     * @param  Closure(Database): array<mixed>  $result
     */
    private function embed(Closure $result): void
    {
        Database::addFilter(
            'children',
            static fn (mixed $value): null => null,
            static fn (mixed $value, Document $document, Database $database): array => $database->getAuthorization()->skip(static fn (): array => $result($database)),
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
            '[{"path":[],"attributes":{"secret":{"filters":["encrypt"],"array":false},"settings":{"filters":["json","encrypt"],"array":false},"codes":{"filters":["encrypt"],"array":true}}},'
            .'{"path":["children",0],"attributes":{"token":{"filters":["encrypt"],"array":false}}},'
            .'{"path":["children",1],"attributes":{"token":{"filters":["encrypt"],"array":false}}}]',
            \json_encode($entry['stored']),
        );
    }

    public function testACachedReadAnswersAsTheReadThatFilledIt(): void
    {
        $expected = ['visible', 'own-value', ['host' => 'json-value'], ['code-one', 'code-two'], ['child-one', 'child-two']];
        $this->assertSame($expected, self::values($this->database->getDocument('parents', 'p1')));

        // Gone from the database: only the cache can answer.
        $this->removeRows(['parents' => ['p1'], 'children' => ['c1', 'c2']]);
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

        $this->assertSame([$this->field('plain', 'x')], $this->store->fields(':plain:x'));
        $this->assertStringNotContainsString('stored', $this->store->entry(':plain:x', ''));
        $this->assertSame('', $this->database->getCacheFieldPrefix($this->database->getCollection('plain')));
    }

    public function testEachVersionReadsItsOwnFieldAndAWriteRemovesBoth(): void
    {
        $this->database->getDocument('parents', 'p1');
        $new = $this->store->fields(':parents:p1');
        $this->assertSame(['encrypted:'.$this->field('parents', 'p1')], $new);

        $this->plant('parents', 'p1', ['$id' => 'p1', '$permissions' => [], 'secret' => 'older-value']);
        $this->assertSame('own-value', $this->handle()->getDocument('parents', 'p1')->getAttribute('secret'));

        $this->database->updateDocument('parents', 'p1', new Document(['secret' => 'changed']));
        $this->assertSame([], $this->store->fields(':parents:p1'));
        $this->assertSame('changed', $this->database->getDocument('parents', 'p1')->getAttribute('secret'));
    }

    /**
     * @return array<string, array{bool}>
     */
    public static function processes(): array
    {
        return ['a process that read nothing yet' => [true], 'one that saw the collection embed values' => [false]];
    }

    #[DataProvider('processes')]
    public function testACollectionThatOnlyEmbedsEncryptedValuesIsCachedAsStored(bool $fresh): void
    {
        $read = function () use ($fresh): mixed {
            if ($fresh) {
                FilterRegistry::forgetEmbedding();
            }

            return self::tokens($this->handle()->getDocument('teams', 'p1'));
        };

        $this->assertSame(['child-one', 'child-two'], $read());
        $this->assertSame(['encrypted:'.$this->field('teams', 'p1')], $this->store->fields(':teams:p1'));
        $this->assertStringNotContainsString('child-one', $this->store->entry(':teams:p1', 'encrypted:'));

        $this->removeRows(['teams' => ['p1'], 'children' => ['c1', 'c2']]);
        $this->assertSame(['child-one', 'child-two'], $read());
    }

    public function testADecodedEntryOfAnotherVersionIsNotServed(): void
    {
        $child = ['$id' => 'c1', '$collection' => 'children', '$permissions' => [], 'token' => 'older-value'];
        $entry = ['$id' => 'p1', '$collection' => 'teams', '$permissions' => [], 'name' => 'team'];

        foreach (['a list' => [$child], 'one document' => $child] as $shape => $children) {
            FilterRegistry::forgetEmbedding();
            $this->store->clear();
            $this->plant('teams', 'p1', [...$entry, 'children' => $children]);

            $this->assertSame(['child-one', 'child-two'], self::tokens($this->database->getDocument('teams', 'p1')), $shape);
            $this->assertStringNotContainsString('child-one', $this->store->entry(':teams:p1', 'encrypted:'), $shape);
        }
    }

    public function testADecodedEntryOfAnotherVersionWithNothingEncryptedIsServed(): void
    {
        $this->plant('teams', 'p2', ['$id' => 'p2', '$collection' => 'teams', '$permissions' => [], 'name' => 'planted', 'children' => []]);

        $this->assertSame('planted', $this->database->getDocument('teams', 'p2')->getAttribute('name'));
    }

    public function testADocumentThatEmbedsNothingKeepsItsFieldUntilItDoes(): void
    {
        $this->assertSame([], self::tokens($this->database->getDocument('teams', 'p2')));
        $this->assertSame([$this->field('teams', 'p2')], $this->store->fields(':teams:p2'));

        $this->database->createDocument('children', new Document(['$id' => 'c3', 'parent' => 'p2', 'token' => 'child-three']));
        $this->database->purgeCachedDocument('teams', 'p2');

        foreach (['fill', 'hit'] as $read) {
            $this->assertSame(['child-three'], self::tokens($this->database->getDocument('teams', 'p2')), $read);
        }
        $this->assertSame(['encrypted:'.$this->field('teams', 'p2')], $this->store->fields(':teams:p2'));
        $this->assertStringNotContainsString('child-three', $this->store->entry(':teams:p2', 'encrypted:'));
    }

    public function testValuesEmbeddedThroughAnotherDocumentAreCachedAsStored(): void
    {
        $this->addGroups();

        foreach (['fill', 'hit'] as $read) {
            $teams = $this->database->getDocument('groups', 'g1')->getAttribute('teams');
            $this->assertIsArray($teams);
            $this->assertInstanceOf(Document::class, $teams[0], $read);
            $this->assertSame(['child-one', 'child-two'], self::tokens($teams[0]), $read);
        }

        $entry = $this->store->entry(':groups:g1', 'encrypted:');
        $this->assertStringNotContainsString('child-one', $entry);
        $this->assertStringContainsString('"path":["teams",0,"children",1]', $entry);
        $this->assertSame(['encrypted:'.$this->field('groups', 'g1')], $this->store->fields(':groups:g1'));
    }

    public function testADecodedEntryIsNotServedForAValueDeepInIt(): void
    {
        $this->addGroups();
        $child = ['$id' => 'c1', '$collection' => 'children', '$permissions' => [], 'token' => 'older-value'];
        $team = ['$id' => 'p1', '$collection' => 'teams', '$permissions' => [], 'children' => [$child]];
        $this->plant('groups', 'g1', ['$id' => 'g1', '$collection' => 'groups', '$permissions' => [], 'teams' => [$team]]);

        $teams = $this->database->getDocument('groups', 'g1')->getAttribute('teams');

        $this->assertIsArray($teams);
        $this->assertInstanceOf(Document::class, $teams[0]);
        $this->assertSame(['child-one', 'child-two'], self::tokens($teams[0]));
    }

    public function testDocumentsWithoutEncryptedValuesAreEmbeddedInTheOldField(): void
    {
        $this->embed(static fn (Database $database): array => $database->find('plain'));

        $this->database->getDocument('teams', 'p1');

        $this->assertSame([$this->field('teams', 'p1')], $this->store->fields(':teams:p1'));
    }

    public function testEmbeddedValuesNotKnownAsStoredAreNotCached(): void
    {
        $results = [
            'array copies' => static fn (Database $database): array => \array_map(static fn (Document $child): array => $child->getArrayCopy(), $database->find('children')),
            'documents built anew' => static fn (Database $database): array => \array_map(static fn (Document $child): Document => new Document($child->getArrayCopy()), $database->find('children')),
            'a changed value' => static fn (Database $database): array => \array_map(static fn (Document $child): Document => $child->setAttribute('token', 'copied-value'), $database->find('children')),
            'deeper than a cached copy is rebuilt' => static fn (Database $database): array => [['nested' => $database->find('children')]],
            'an unknown collection' => static fn (): array => [new Document(['$id' => 'c1', '$collection' => 'elsewhere', 'token' => 'copied-value'])],
        ];

        foreach ($results as $name => $result) {
            FilterRegistry::forgetEmbedding();
            $this->embed($result);
            $this->database->getDocument('teams', 'p1');
            $this->database->getDocument('parents', 'p1');

            $this->assertSame([], $this->store->fields(':teams:p1'), $name);
            $this->assertSame([], $this->store->fields(':parents:p1'), $name);
        }
    }

    public function testAMappedTypeIsCachedAsStored(): void
    {
        $this->database->setDocumentType('teams', MappedDocument::class);
        $this->database->setDocumentType('children', MappedDocument::class);
        $teams = $this->database->getCollection('teams');

        $this->assertInstanceOf(MappedDocument::class, $this->database->getDocument('teams', 'p1'));
        $this->assertStringNotContainsString('child-one', $this->store->entry(':teams:p1', 'encrypted:'));
        $this->assertNotSame('', $this->store->entry(':teams:p1', 'encrypted:'));

        $written = [
            'find' => $this->database->find('teams', [Query::equal('$id', ['p1'])])[0],
            'update' => $this->database->updateDocument('teams', 'p1', new Document(['name' => 'renamed'])),
        ];
        foreach ($written as $source => $document) {
            $form = $this->database->toCacheForm($teams, $document);
            $this->assertNotNull($form, $source);
            $this->assertCount(2, $form['stored'], $source);
            $this->assertStringNotContainsString('child-one', \json_encode($form, JSON_THROW_ON_ERROR), $source);
        }

        $created = $this->database->createDocument('children', new Document(['$id' => 'c9', 'parent' => 'x', 'token' => 'created-value']));
        $form = $this->database->toCacheForm($this->database->getCollection('children'), $created);
        $this->assertNotNull($form);
        $this->assertStringNotContainsString('created-value', \json_encode($form, JSON_THROW_ON_ERROR));
    }

    public function testADocumentReadElsewhereIsNotCached(): void
    {
        $document = new Document($this->database->getDocument('parents', 'p1')->getArrayCopy());

        $this->assertNull($this->database->toCacheForm($this->database->getCollection('parents'), $document));
    }

    public function testAValueDecodedFromNullIsDecodedAgain(): void
    {
        Database::addFilter('encrypt', static fn (mixed $value): mixed => $value, static fn (mixed $value): mixed => $value ?? 'default '.\count(self::$decoded));
        $this->database->createDocument('parents', new Document(['$id' => 'p3']));

        self::$decoded = [];

        $this->assertSame('default 0', $this->database->getDocument('parents', 'p3')->getAttribute('secret'));
        self::$decoded[] = 'changed';
        $this->assertSame('default 1', $this->database->getDocument('parents', 'p3')->getAttribute('secret'));
    }

    public function testAnObjectChangedInPlaceIsNotCached(): void
    {
        $collection = $this->database->getCollection('parents');
        $this->database->updateDocument('parents', 'p1', new Document(['settings' => ['owner' => ['$id' => 'o1', 'note' => 'before']]]));

        foreach (['fill', 'hit'] as $read) {
            $document = $this->database->getDocument('parents', 'p1');
            $this->assertNotNull($this->database->toCacheForm($collection, $document), $read);

            $settings = $document->getAttribute('settings');
            $this->assertIsArray($settings);
            $this->assertInstanceOf(Document::class, $settings['owner']);
            $settings['owner']->setAttribute('note', 'after');
            $this->assertNull($this->database->toCacheForm($collection, $document), $read);
        }
    }

    public function testACallerOwnedCacheHoldsNoEncryptedValue(): void
    {
        foreach (['parents', 'teams'] as $name) {
            $this->database->withCache($name, fn (): Document => $this->database->getDocument($name, 'p1'));
            $this->database->withCache($name.'-list', fn (): array => $this->database->find($name));
            $this->assertSame('', $this->store->all($name.'#'), $name);
            $this->assertSame('', $this->store->all($name.'-list#'), $name);
        }

        $this->database->withCache('plain', fn (): Document => $this->database->getDocument('plain', 'x'));
        $this->assertStringContainsString('plain-value', $this->store->all('plain#'));
    }

    public function testRelatedCollectionsShareThePrefix(): void
    {
        $this->database->createCollection(Collection::create('books', attributes: [Attribute::string('title')]));
        $this->assertSame('', $this->database->getCacheFieldPrefix($this->database->getCollection('books')));

        $this->database->createRelationship('books', Relationship::manyToOne('children', key: 'child'));

        $this->assertSame('encrypted:', $this->database->getCacheFieldPrefix($this->database->getCollection('books')));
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
        $this->assertSame(self::values($document), self::values($this->database->fromCacheForm('parents', $form['document'], $form['stored'])));
    }

    public function testAChangedValueIsNotCached(): void
    {
        $collection = $this->database->getCollection('parents');
        $document = $this->database->getDocument('parents', 'p1')->setAttribute('secret', 'masked');

        $this->assertNull($this->database->toCacheForm($collection, $document));
    }
}
