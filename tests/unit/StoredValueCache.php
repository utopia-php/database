<?php

namespace Tests\Unit;

/**
 * Shows the entries a document has in the cache.
 */
final class StoredValueCache extends HashAwareMemoryCache
{
    /**
     * The hash fields of the documents entries of the key ending so, without the ones the cache keeps for itself.
     *
     * @return list<string>
     */
    public function fields(string $suffix): array
    {
        $fields = [];
        foreach (\array_keys($this->store) as $stored) {
            [$key, $field] = \explode("\0", (string) $stored) + ['', ''];
            if (\str_ends_with($key, $suffix) && \preg_match('/^[0-9a-f]{32}$/', $field) === 1) {
                $fields[] = $field;
            }
        }

        return $fields;
    }

    /**
     * @return array<mixed>
     */
    public function entry(string $suffix, string $field): array
    {
        foreach ($this->store as $stored => $entry) {
            [$key, $name] = \explode("\0", (string) $stored) + ['', ''];
            if (\str_ends_with($key, $suffix) && $name === $field) {
                return \is_array($entry['data'] ?? null) ? $entry['data'] : [];
            }
        }

        return [];
    }

    /**
     * The keys of the values saved under the keys starting so.
     *
     * @return list<string>
     */
    public function keys(string $prefix): array
    {
        $keys = [];
        foreach (\array_keys($this->store) as $stored) {
            [$key] = \explode("\0", (string) $stored);
            if (\str_starts_with($key, $prefix) && ! \str_contains($key, '#epoch')) {
                $keys[] = $key;
            }
        }

        return $keys;
    }

    /**
     * Everything saved under the keys starting so.
     */
    public function all(string $prefix): string
    {
        $entries = '';
        foreach ($this->store as $stored => $entry) {
            if (\str_starts_with((string) $stored, $prefix) && ! \str_contains((string) $stored, '#epoch') && ($entry['data'] ?? false) !== false) {
                $entries .= \json_encode($entry, JSON_THROW_ON_ERROR);
            }
        }

        return $entries;
    }

    public function clear(): void
    {
        $this->store = [];
    }
}
