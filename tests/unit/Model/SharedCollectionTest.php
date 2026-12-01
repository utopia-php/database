<?php

namespace Tests\Unit\Model;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Document;
use Utopia\Database\Index;
use Utopia\Database\SetType;

final class SharedCollectionTest extends TestCase
{
    public function testFreezingLeavesTheOriginalAPlainCollection(): void
    {
        $collection = $this->collection();
        $frozen = $collection->frozen();

        $this->assertSame(Collection::class, $collection::class);
        $this->assertSame($collection->getArrayCopy(), $frozen->getArrayCopy());
    }

    /**
     * @return array<string, array{\Closure(Collection): Document}>
     */
    public static function reads(): array
    {
        return [
            'getAttribute' => [static function (Collection $collection): Document {
                $attributes = $collection->getAttribute('attributes');
                self::assertIsArray($attributes);
                self::assertInstanceOf(Document::class, $attributes[0]);

                return $attributes[0];
            }],
            'array access' => [static function (Collection $collection): Document {
                $attributes = $collection['attributes'];
                self::assertIsArray($attributes);
                self::assertInstanceOf(Document::class, $attributes[0]);

                return $attributes[0];
            }],
            'getDocuments' => [static fn (Collection $collection): Document => $collection->getDocuments('attributes')[0]],
            'iteration' => [static function (Collection $collection): Document {
                foreach ($collection as $key => $value) {
                    if ($key === 'attributes' && \is_array($value) && $value[0] instanceof Document) {
                        return $value[0];
                    }
                }
                self::fail('Iteration did not reach the attributes');
            }],
            'getAttributes' => [static function (Collection $collection): Document {
                $attributes = $collection->getAttributes()['attributes'] ?? null;
                self::assertIsArray($attributes);
                self::assertInstanceOf(Document::class, $attributes[0]);

                return $attributes[0];
            }],
            'exchangeArray' => [static function (Collection $collection): Document {
                $previous = $collection->exchangeArray([]);
                $attributes = $previous['attributes'] ?? null;
                self::assertIsArray($attributes);
                self::assertInstanceOf(Document::class, $attributes[0]);

                return $attributes[0];
            }],
        ];
    }

    /**
     * @param  \Closure(Collection): Document  $read
     */
    #[DataProvider('reads')]
    public function testAWriteToANestedDocumentStaysInTheCloneThatReadIt(\Closure $read): void
    {
        $frozen = $this->collection()->frozen();
        $writer = clone $frozen;
        $reader = clone $frozen;
        $later = clone $writer;

        $read($writer)->setAttribute('size', 999);

        foreach ([$frozen, $reader, $later, clone $frozen] as $other) {
            $this->assertSame(128, $other->getDocuments('attributes')[0]->getAttribute('size'));
        }
    }

    public function testAWriteToTheFrozenOriginalNeverReachesTheFrozenCopy(): void
    {
        $collection = $this->collection();
        $frozen = $collection->frozen();

        $collection->getDocuments('attributes')[0]->setAttribute('size', 999);
        $collection->getDocuments('indexes')[0]->setAttribute('attributes', ['other']);

        $this->assertSame(128, $frozen->getDocuments('attributes')[0]->getAttribute('size'));
        $this->assertSame(128, (clone $frozen)->getDocuments('attributes')[0]->getAttribute('size'));
        $this->assertSame(['title'], (clone $frozen)->getDocuments('indexes')[0]->getAttribute('attributes'));
    }

    public function testAnIndexWriteStaysInTheCloneThatReadIt(): void
    {
        $frozen = $this->collection()->frozen();
        $writer = clone $frozen;

        $writer->getDocuments('indexes')[0]->setAttribute('attributes', ['other']);

        $this->assertSame(['title'], $frozen->getDocuments('indexes')[0]->getAttribute('attributes'));
        $this->assertSame(['title'], (clone $frozen)->getDocuments('indexes')[0]->getAttribute('attributes'));
    }

    public function testACloneKeepsTheModelsAndFingerprintBuiltBeforeIt(): void
    {
        $frozen = $this->collection()->frozen();
        $fingerprint = $frozen->fingerprint();
        $attributes = $frozen->attributes();
        $indexes = $frozen->indexes();

        $clone = clone $frozen;

        $this->assertSame($attributes, $clone->attributes());
        $this->assertSame($indexes, $clone->indexes());
        $this->assertSame($fingerprint, $clone->fingerprint());

        $clone->getAttribute('attributes');

        $this->assertSame($attributes, $clone->attributes());
        $this->assertSame($fingerprint, $clone->fingerprint());
    }

    public function testASchemaChangeOnACloneRebuildsOnlyItsModels(): void
    {
        $frozen = $this->collection()->frozen();
        $fingerprint = $frozen->fingerprint();
        $clone = clone $frozen;

        $clone->setAttribute('attributes', Attribute::integer('pages')->toDocument(), SetType::Append);

        $this->assertSame(['title', 'pages'], $this->attributeKeys($clone));
        $this->assertNotSame($fingerprint, $clone->fingerprint());
        $this->assertSame(['title'], $this->attributeKeys($frozen));
        $this->assertSame(['title'], $this->attributeKeys(clone $frozen));
        $this->assertSame($fingerprint, (clone $frozen)->fingerprint());
    }

    public function testReadingAMissingKeyDoesNotCreateIt(): void
    {
        $clone = clone $this->collection()->frozen();

        $this->assertNull($clone->getAttribute('missing'));
        $this->assertFalse($clone->offsetExists('missing'));
        $this->assertArrayNotHasKey('missing', $clone->getArrayCopy());
    }

    public function testANestedWriteSetBackRebuildsTheModels(): void
    {
        $clone = clone $this->collection()->frozen();

        $clone->getDocuments('attributes')[0]->setAttribute('size', 256);
        $clone->setAttribute('attributes', $clone->getAttribute('attributes'));

        $this->assertSame(256, $clone->attributes()[0]->size);
    }

    public function testAnExportedCopyCarriesNoSharedDocument(): void
    {
        $frozen = $this->collection()->frozen();
        $clone = clone $frozen;

        $export = $clone->getArrayCopy();
        $this->assertIsArray($export['attributes']);
        $this->assertIsArray($export['attributes'][0]);

        $this->assertSame($frozen->getArrayCopy(), $export);
    }

    private function collection(): Collection
    {
        $collection = Collection::create(
            id: 'books',
            attributes: [Attribute::string('title', 128)],
            indexes: [Index::key('by_title', ['title'])],
        );
        $collection->attributes();
        $collection->indexes();

        return $collection;
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Collection $collection): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $collection->attributes());
    }
}
