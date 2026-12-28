<?php

namespace Tests\E2E\Adapter\Scopes;

use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Hook\Preimages;
use Utopia\Database\Permission;
use Utopia\Database\Preimage;
use Utopia\Database\Query;
use Utopia\Database\Role;

/**
 * Pre-images through each adapter: its own reads for update, sequence lookups and transactions.
 */
trait PreimageTests
{
    public function testPreimagesOfSingleWrites(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = $this->preimageCollection($database, 'preimage_single', ['a', 'b']);
        $recorder = $this->preimageRecorder();
        $database->addHook($recorder);

        try {
            $database->updateDocument($collection, 'a', new Document(['title' => 'changed']));
            $database->increaseDocumentAttribute($collection, 'a', 'views', 5);
            $database->deleteDocument($collection, 'b');
            $created = $database->createDocument($collection, new Document([Document::ID => 'c', 'title' => 'c', 'views' => 1]));

            $this->assertSame(["{$collection}/a", "{$collection}/a", "{$collection}/b", "{$collection}/c:absent"], $this->preimageNames($recorder->captured));
            $this->assertSame(['a', 'changed', 'b', null], \array_map(
                static fn (Preimage $preimage): mixed => $preimage->before?->getAttribute('title'),
                $recorder->captured,
            ));
            $this->assertEquals($created->getSequence(), $recorder->captured[3]->sequence);
            foreach ($recorder->captured as $preimage) {
                $this->assertTrue($preimage->confirmed);
            }
        } finally {
            $database->removeHook($recorder);
            $database->deleteCollection($collection);
        }
    }

    public function testPreimagesOfBatchesInSequenceOrder(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = $this->preimageCollection($database, 'preimage_batch', ['c', 'a', 'b', 'd']);
        $recorder = $this->preimageRecorder();
        $database->addHook($recorder);

        try {
            $database->updateDocuments($collection, new Document(['title' => 'changed']), [Query::equal(Document::ID, ['b', 'c', 'a'])]);
            $updated = $recorder->captured;
            $database->deleteDocuments($collection, [Query::equal(Document::ID, ['d', 'a'])]);
            $deleted = \array_slice($recorder->captured, \count($updated));

            $this->assertSame(["{$collection}/c", "{$collection}/a", "{$collection}/b"], $this->preimageNames($updated));
            $this->assertSame(['c', 'a', 'b'], \array_map(static fn (Preimage $preimage): mixed => $preimage->before?->getAttribute('title'), $updated));
            $this->assertSame(["{$collection}/a", "{$collection}/d"], $this->preimageNames($deleted));
            $this->assertSame(['changed', 'd'], \array_map(static fn (Preimage $preimage): mixed => $preimage->before?->getAttribute('title'), $deleted));
        } finally {
            $database->removeHook($recorder);
            $database->deleteCollection($collection);
        }
    }

    public function testPreimagesOfUpserts(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = $this->preimageCollection($database, 'preimage_upsert', ['b', 'a']);
        $recorder = $this->preimageRecorder();
        $database->addHook($recorder);

        try {
            $database->upsertDocuments($collection, \array_map(
                static fn (string $id): Document => new Document([Document::ID => $id, 'title' => 'upserted', 'views' => 2]),
                ['a', 'new', 'b'],
            ));
            $database->upsertDocument($collection, new Document([Document::ID => 'a', 'title' => 'again', 'views' => 2]));

            $this->assertSame(["{$collection}/b", "{$collection}/a", "{$collection}/a"], $this->preimageNames($recorder->captured));
            $this->assertSame(['b', 'a', 'upserted'], \array_map(
                static fn (Preimage $preimage): mixed => $preimage->before?->getAttribute('title'),
                $recorder->captured,
            ));
        } finally {
            $database->removeHook($recorder);
            $database->deleteCollection($collection);
        }
    }

    public function testNoPreimagesFromARolledBackTransaction(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $collection = $this->preimageCollection($database, 'preimage_rollback', ['a']);
        $recorder = $this->preimageRecorder();
        $database->addHook($recorder);

        try {
            $error = null;
            try {
                $database->withTransaction(function () use ($database, $collection): void {
                    $database->updateDocument($collection, 'a', new Document(['title' => 'changed']));
                    throw new \RuntimeException('roll back');
                });
            } catch (\RuntimeException $thrown) {
                $error = $thrown;
            }

            $this->assertSame('roll back', $error->getMessage());

            $this->assertSame([], $recorder->captured);
            $this->assertSame('a', $database->getDocument($collection, 'a')->getAttribute('title'));
        } finally {
            $database->removeHook($recorder);
            $database->deleteCollection($collection);
        }
    }

    /**
     * A collection holding a document per id, in the order given, so their sequences follow it.
     *
     * @param  list<string>  $ids
     */
    private function preimageCollection(Database $database, string $id, array $ids): string
    {
        $id .= '_'.\uniqid();
        $database->createCollection(Collection::create(
            id: $id,
            attributes: [
                Attribute::string(key: 'title', size: 64),
                Attribute::integer(key: 'views'),
            ],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ],
            documentSecurity: false,
        ));
        foreach ($ids as $document) {
            $database->createDocument($id, new Document([Document::ID => $document, 'title' => $document, 'views' => 1]));
        }

        return $id;
    }

    /**
     * @return Preimages&object{captured: list<Preimage>}
     */
    private function preimageRecorder(): Preimages
    {
        return new class () implements Preimages {
            /** @var list<Preimage> */
            public array $captured = [];

            #[\Override]
            public function capture(Preimage $preimage): void
            {
                $this->captured[] = $preimage;
            }
        };
    }

    /**
     * @param  list<Preimage>  $preimages
     * @return list<string> One `collection/id` per pre-image, ending in `:absent` when no row was stored
     */
    private function preimageNames(array $preimages): array
    {
        return \array_map(
            static fn (Preimage $preimage): string => $preimage->collection.'/'.$preimage->id.($preimage->existed() ? '' : ':absent'),
            $preimages,
        );
    }
}
