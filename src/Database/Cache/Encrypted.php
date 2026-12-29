<?php

namespace Utopia\Database\Cache;

use SplObjectStorage;
use Utopia\Database\Document;
use Utopia\Database\Filter;

/**
 * The values of `encrypt` filters a read left as they are stored, so the document it returns can be cached before they
 * are decoded.
 *
 * What the filters of a document embed is only known from their result. A value is found there by where it was read
 * and what it is: a document with other values under the same names, such as one a user stored as JSON, is left alone.
 *
 * @internal
 *
 * @phpstan-type Attributes array<string, array{filters: list<string>, array: bool}>
 * @phpstan-type Place array{path: list<int|string>, attributes: Attributes}
 */
final class Encrypted
{
    public const string FILTER = 'encrypt';

    /** @var array<string, array<string, array<string, list<array{class: class-string<Document>, row: array<string, mixed>, stored: mixed, filters: list<string>, array: bool}>>>> By collection, document and attribute. */
    private array $values = [];

    private bool $cacheable = true;

    private ?Document $decoded = null;

    /**
     * Whether one of the filters is the application's, so may return documents it read.
     *
     * @param  list<string>  $filters
     */
    public static function canReturnDocuments(array $filters): bool
    {
        foreach ($filters as $filter) {
            if (Filter::tryFrom($filter) === null) {
                return true;
            }
        }

        return false;
    }

    /**
     * Keep the attributes the document holds as stored, to find them where a filter returns it.
     *
     * @param  Attributes  $attributes
     */
    public function keep(Document $document, string $collection, array $attributes): void
    {
        if ($attributes === []) {
            return;
        }

        // As it was read: what a filter does to it later does not change how the value decodes. A clone would follow a
        // document that embeds itself without end.
        $row = \iterator_to_array($document);
        foreach ($attributes as $key => $attribute) {
            $this->values[$collection][$document->getId()][$key][] = ['class' => $document::class, 'row' => $row, 'stored' => $document->getAttribute($key), ...$attribute];
        }
    }

    /**
     * Keep what the document, and the ones it embeds, hold as stored at the places.
     *
     * @param  list<Place>  $places
     */
    public function keepAt(Document $document, array $places): void
    {
        foreach ($places as ['path' => $path, 'attributes' => $attributes]) {
            $node = $document;
            foreach ($path as $segment) {
                $node = $node[$segment] ?? null;
                if (! $node instanceof Document && ! \is_array($node)) {
                    continue 2;
                }
            }
            if (\is_array($node)) {
                /** @var array<string, mixed> $row */
                $row = $node;
                $node = new Document($row);
            }
            $this->keep($node, $node->getCollection(), $attributes);
        }
    }

    /**
     * Where a value was read as stored: only at an attribute of a document when it was read there, else everywhere.
     *
     * @return list<array{collection: string, document: Document, attribute: string, filters: list<string>}>
     */
    public function sourcesOf(string $value, string $collection, string $id, string $attribute): array
    {
        $sources = [];
        foreach ($this->values as $name => $documents) {
            foreach ($documents as $document => $attributes) {
                foreach ($attributes as $key => $reads) {
                    foreach ($reads as $read) {
                        if ($read['stored'] !== $value && ! (\is_array($read['stored']) && \in_array($value, $read['stored'], true))) {
                            continue;
                        }
                        // Set after it is built, which would take an array that names a collection for a document.
                        $source = $read['class']::fromArray([]);
                        $source->exchangeArray($read['row']);
                        $source = ['collection' => $name, 'document' => $source, 'attribute' => $key, 'filters' => $read['filters']];
                        if ([(string) $name, (string) $document, (string) $key] === [$collection, $id, $attribute]) {
                            return [$source];
                        }
                        $sources[] = $source;
                        break;
                    }
                }
            }
        }

        return $sources;
    }

    /**
     * What the document to write next held as stored is decoded. A second pass could take a decoded value for the
     * stored one of another document.
     */
    public function markDecoded(Document $document): void
    {
        $this->decoded = $document;
    }

    /**
     * Whether the document was marked, once.
     */
    public function takeDecoded(Document $document): bool
    {
        if ($this->decoded !== $document) {
            return false;
        }
        $this->decoded = null;

        return true;
    }

    /**
     * For a document that may embed values that are decoded.
     */
    public function preventCaching(): void
    {
        $this->cacheable = false;
    }

    public function isCacheable(): bool
    {
        return $this->cacheable;
    }

    /**
     * Find the places where a document holds values as stored.
     *
     * @param  array{attributes: Attributes, embedding: list<string>}  $deferred  Its own, and the attributes that may embed others
     * @return list<Place>
     */
    public function find(Document $document, array $deferred): array
    {
        $places = $deferred['attributes'] === [] ? [] : [['path' => [], 'attributes' => $deferred['attributes']]];
        if ($this->values === []) {
            return $places;
        }

        /** @var SplObjectStorage<Document, null> $parents */
        $parents = new SplObjectStorage();
        $parents->offsetSet($document);
        foreach ($deferred['embedding'] as $key) {
            $this->collect($document->getAttribute($key), [$key], $parents, $places);
        }

        return $places;
    }

    /**
     * @param  list<int|string>  $path
     * @param  SplObjectStorage<Document, null>  $parents  The documents the value is in
     * @param  list<Place>  $places
     */
    private function collect(mixed $value, array $path, SplObjectStorage $parents, array &$places): void
    {
        $document = $value instanceof Document ? $value : null;
        if ($document !== null) {
            if ($parents->offsetExists($document)) {
                return;
            }
            $parents->offsetSet($document);
            $value = \iterator_to_array($document);
        } elseif (! \is_array($value)) {
            return;
        }

        $attributes = $this->attributesOf($value);
        if ($attributes !== []) {
            $places[] = ['path' => $path, 'attributes' => $attributes];
        }
        foreach ($value as $key => $item) {
            if (! isset($attributes[$key]) && (\is_array($item) || $item instanceof Document)) {
                $this->collect($item, [...$path, $key], $parents, $places);
            }
        }

        if ($document !== null) {
            $parents->offsetUnset($document);
        }
    }

    /**
     * @param  array<mixed>  $row
     * @return Attributes
     */
    private function attributesOf(array $row): array
    {
        $collection = $row[Document::COLLECTION] ?? null;
        $id = $row[Document::ID] ?? '';
        if (! \is_string($collection) || ! \is_string($id)) {
            return [];
        }

        $attributes = [];
        foreach ($this->values[$collection][$id] ?? [] as $key => $reads) {
            foreach ($reads as $read) {
                if (\array_key_exists($key, $row) && $row[$key] === $read['stored']) {
                    $attributes[$key] = ['filters' => $read['filters'], 'array' => $read['array']];
                    break;
                }
            }
        }

        return $attributes;
    }

    /**
     * The array of a document to cache, with no document left in it, so decoding the ones it embeds does not reach it.
     *
     * @return array<mixed>
     */
    public static function toCacheArray(Document $document): array
    {
        return self::withoutDocuments($document->getArrayCopy());
    }

    /**
     * @param  array<mixed>  $copy
     * @return array<mixed>
     */
    private static function withoutDocuments(array $copy): array
    {
        foreach ($copy as $key => $item) {
            if ($item instanceof Document) {
                $copy[$key] = self::toCacheArray($item);
            } elseif (\is_array($item)) {
                $copy[$key] = self::withoutDocuments($item);
            }
        }

        return $copy;
    }

    /**
     * The places a cached copy says it holds values as stored at, or null when it does not say so for every one of its
     * own, or names one it does not hold, or a filter that is not known.
     *
     * @param  array<mixed>  $document
     * @param  list<string>  $expected  The document's own attributes with an `encrypt` filter
     * @param  callable(string): bool  $isFilter
     * @return list<Place>|null
     */
    public static function fromCacheEntry(mixed $places, array $document, array $expected, callable $isFilter): ?array
    {
        if (! \is_array($places) || ! \array_is_list($places)) {
            return null;
        }

        $parsed = [];
        $own = [];
        $seen = [];
        foreach ($places as $place) {
            $path = \is_array($place) ? $place['path'] ?? null : null;
            $attributes = \is_array($place) ? $place['attributes'] ?? null : null;
            if (! \is_array($path) || ! \array_is_list($path) || ! \is_array($attributes) || $attributes === []) {
                return null;
            }

            $node = $document;
            $segments = [];
            foreach ($path as $segment) {
                if (! \is_int($segment) && ! \is_string($segment)) {
                    return null;
                }
                $segments[] = $segment;
                $node = $node[$segment] ?? null;
                if (! \is_array($node)) {
                    return null;
                }
            }

            $checked = [];
            foreach ($attributes as $key => $attribute) {
                $filters = \is_array($attribute) ? $attribute['filters'] ?? null : null;
                $array = \is_array($attribute) ? $attribute['array'] ?? null : null;
                if (! \is_array($filters) || ! \in_array(self::FILTER, $filters, true) || ! \is_bool($array) || ! \array_key_exists($key, $node)) {
                    return null;
                }
                $names = [];
                foreach ($filters as $filter) {
                    if (! \is_string($filter) || ! $isFilter($filter)) {
                        return null;
                    }
                    $names[] = $filter;
                }
                $checked[(string) $key] = ['filters' => $names, 'array' => $array];
            }

            $name = \serialize($segments);
            if (isset($seen[$name])) {
                return null;
            }
            $seen[$name] = true;
            if ($segments === []) {
                $own = $checked;
            }
            $parsed[] = ['path' => $segments, 'attributes' => $checked];
        }

        foreach ($expected as $key) {
            if (! isset($own[$key]) && \array_key_exists($key, $document) && $document[$key] !== []) {
                return null;
            }
        }

        return $parsed;
    }
}
