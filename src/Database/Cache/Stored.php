<?php

namespace Utopia\Database\Cache;

use Closure;
use Utopia\Database\Collection;
use Utopia\Database\Document;
use Utopia\Database\Filter;
use WeakMap;

/**
 * Puts a document in the form a cache may hold: every value of an attribute with the `encrypt` filter as it is stored,
 * in the document and in the ones it embeds.
 *
 * A filter is a callback, so what it embeds is only known from its result: a document names its collection, and that
 * collection says which of its values are encrypted.
 *
 * @internal
 *
 * @phpstan-type Form array{stored: mixed, decoded: mixed, filters: list<string>, array: bool}
 * @phpstan-type Place array{path: list<int|string>, attributes: array<string, array{filters: list<string>, array: bool}>}
 * @phpstan-type Profile array{encrypted: array<string, true>, skipped: array<string, true>, open: bool}
 */
final class Stored
{
    public const string FILTER = 'encrypt';

    /** @var WeakMap<Document, array<string, Form|null>>|null How each encrypted value of a document was read. */
    private static ?WeakMap $forms = null;

    /** @var array<string, Profile|null> */
    private array $profiles = [];

    private bool $embeds = false;

    /**
     * @param  Closure(string): (Collection|null)  $find
     */
    public function __construct(private readonly Closure $find)
    {
    }

    /**
     * Keep how the encrypted values of a document were read, for as long as the document lives.
     *
     * @param  array<string, Form|null>  $forms  By attribute, null for a value that cannot be cached
     */
    public static function remember(Document $document, array $forms): void
    {
        if ($forms === [] && ! isset(self::forms()[$document])) {
            return;
        }

        self::forms()[$document] = $forms;
    }

    /**
     * @param  list<string>  $filters  The filters that decoded it, in the order they encode
     * @return Form|null
     */
    public static function form(mixed $stored, mixed $decoded, array $filters, bool $array): ?array
    {
        $supported = true;
        $decoded = self::snapshot($decoded, $supported);

        return $supported ? ['stored' => $stored, 'decoded' => $decoded, 'filters' => $filters, 'array' => $array] : null;
    }

    /**
     * Refuse to cache a document for a value it has under this key, unless that is empty.
     */
    public static function refuse(Document $document, string $key): void
    {
        self::remember($document, [...(self::forms()[$document] ?? []), $key => null]);
    }

    public static function isRemembered(Document $document, string $key): bool
    {
        return \array_key_exists($key, self::forms()[$document] ?? []);
    }

    /**
     * Keep for a copy, and the documents it embeds, how the values of the original were read.
     */
    public static function carry(Document $from, Document $to): void
    {
        $forms = self::forms();
        if (\count($forms) === 0) {
            return;
        }

        if (isset($forms[$from])) {
            $forms[$to] = $forms[$from];
        }

        foreach ($from as $key => $value) {
            $copy = $to->offsetExists($key) ? $to->offsetGet($key) : null;
            if ($value instanceof Document && $copy instanceof Document) {
                self::carry($value, $copy);
            } elseif (\is_array($value) && \is_array($copy)) {
                foreach ($value as $index => $item) {
                    $itemCopy = $copy[$index] ?? null;
                    if ($item instanceof Document && $itemCopy instanceof Document) {
                        self::carry($item, $itemCopy);
                    }
                }
            }
        }
    }

    /**
     * What a collection's attributes say about the values of its documents: which are encrypted, which hold data the
     * library alone decodes (skipped), and whether another filter may embed documents (open).
     *
     * @return Profile
     */
    public static function profile(Collection $collection): array
    {
        $profile = ['encrypted' => [], 'skipped' => [], 'open' => false];

        foreach ($collection->attributes() as $attribute) {
            if ($attribute->filters === []) {
                continue;
            }
            if (\in_array(self::FILTER, $attribute->filters, true)) {
                $profile['encrypted'][$attribute->key] = true;

                continue;
            }

            $library = true;
            foreach ($attribute->filters as $filter) {
                $library = $library && Filter::tryFrom($filter) !== null;
            }
            if ($library) {
                $profile['skipped'][$attribute->key] = true;
            } else {
                $profile['open'] = true;
            }
        }

        return $profile;
    }

    /**
     * Whether a value has a document, at any depth, of a collection with encrypted attributes, or of one not found.
     */
    public function isEncrypted(mixed $value): bool
    {
        if ($value instanceof Document) {
            $value = \iterator_to_array($value);
        }
        if (! \is_array($value)) {
            return false;
        }

        $name = $value[Document::COLLECTION] ?? null;
        $skipped = [];
        if (\is_string($name) && $name !== '') {
            $profile = $this->find($name);
            if ($profile === null || $profile['encrypted'] !== []) {
                return true;
            }
            $skipped = $profile['skipped'];
        }

        foreach ($value as $key => $item) {
            if (! isset($skipped[$key]) && $this->isEncrypted($item)) {
                return true;
            }
        }

        return false;
    }

    /**
     * The array copy of a document with its encrypted values as stored, where they are, and whether it embeds a
     * document of a collection with encrypted attributes. Null when such a value is not the one that was decoded.
     *
     * @return array{document: array<string, mixed>, stored: list<Place>, embeds: bool}|null
     */
    public function take(Collection $collection, Document $document): ?array
    {
        $this->embeds = false;
        $profile = $this->profiles[$collection->getId()] ??= self::profile($collection);
        $copy = $document->getArrayCopy();
        $stored = [];

        if (! $this->replace($document, $copy, $profile, [], $stored)) {
            return null;
        }

        /** @var array<string, mixed> $copy */
        return ['document' => $copy, 'stored' => $stored, 'embeds' => $this->embeds];
    }

    /**
     * @param  array<int|string, mixed>  $copy
     * @param  Profile  $profile
     * @param  list<int|string>  $path
     * @param  list<Place>  $stored
     */
    private function replace(Document $document, array &$copy, array $profile, array $path, array &$stored): bool
    {
        $forms = self::forms()[$document] ?? [];
        $encrypted = $profile['encrypted'] + $forms;
        $attributes = [];

        foreach ($encrypted as $key => $_) {
            $value = $document->offsetExists($key) ? $document->offsetGet($key) : null;
            $form = $forms[$key] ?? null;
            if ($form === null) {
                if ($value !== null && $value !== []) {
                    return false;
                }

                continue;
            }
            if (! $document->offsetExists($key)) {
                continue;
            }

            $supported = true;
            if (self::snapshot($value, $supported) !== $form['decoded'] || ! $supported) {
                return false;
            }
            $copy[$key] = $form['stored'];
            $attributes[$key] = ['filters' => $form['filters'], 'array' => $form['array']];
        }

        if ($attributes !== []) {
            $stored[] = ['path' => $path, 'attributes' => $attributes];
        }

        foreach ($document as $key => $value) {
            if ((! $value instanceof Document && ! \is_array($value)) || isset($profile['skipped'][$key]) || \array_key_exists($key, $encrypted)) {
                continue;
            }
            if (! $this->replaceIn($value, $copy[$key], [...$path, $key], $stored)) {
                return false;
            }
        }

        return true;
    }

    /**
     * @param  Document|array<mixed>  $value
     * @param  list<int|string>  $path
     * @param  list<Place>  $stored
     */
    private function replaceIn(Document|array $value, mixed &$copy, array $path, array &$stored): bool
    {
        if ($value instanceof Document) {
            return $this->replaceDocument($value, $copy, $path, $stored);
        }

        // An array that names a collection was a document once: how its values were read is not known.
        if (isset($value[Document::COLLECTION])) {
            return ! $this->isEncrypted($value);
        }

        foreach ($value as $index => $item) {
            if ($item instanceof Document && \is_array($copy)) {
                if (! $this->replaceDocument($item, $copy[$index], [...$path, $index], $stored)) {
                    return false;
                }
            } elseif (\is_array($item) && $this->isEncrypted($item)) {
                // A document is built again from a cached copy down to this depth only.
                return false;
            }
        }

        return true;
    }

    /**
     * @param  list<int|string>  $path
     * @param  list<Place>  $stored
     */
    private function replaceDocument(Document $document, mixed &$copy, array $path, array &$stored): bool
    {
        $name = $document->getCollection();
        if ($name === '') {
            return ! isset(self::forms()[$document]) && ! $this->isEncrypted($document);
        }

        $profile = $this->find($name);
        if ($profile === null || ! \is_array($copy)) {
            return false;
        }
        $this->embeds = $this->embeds || $profile['encrypted'] !== [];

        return $this->replace($document, $copy, $profile, $path, $stored);
    }

    /**
     * @return Profile|null
     */
    private function find(string $name): ?array
    {
        if (! \array_key_exists($name, $this->profiles)) {
            $collection = ($this->find)($name);
            $this->profiles[$name] = $collection === null ? null : self::profile($collection);
        }

        return $this->profiles[$name];
    }

    /**
     * A copy that later changes to the value do not reach. An object other than a document cannot be copied so.
     */
    private static function snapshot(mixed $value, bool &$supported): mixed
    {
        if ($value instanceof Document) {
            $value = \iterator_to_array($value);
        }
        if (\is_object($value)) {
            $supported = false;

            return null;
        }
        if (! \is_array($value)) {
            return $value;
        }

        foreach ($value as $key => $item) {
            if (\is_array($item) || \is_object($item)) {
                $value[$key] = self::snapshot($item, $supported);
            }
        }

        return $value;
    }

    /**
     * @return WeakMap<Document, array<string, Form|null>>
     */
    private static function forms(): WeakMap
    {
        if (self::$forms === null) {
            /** @var WeakMap<Document, array<string, Form|null>> $forms */
            $forms = new WeakMap();
            self::$forms = $forms;
        }

        return self::$forms;
    }
}
