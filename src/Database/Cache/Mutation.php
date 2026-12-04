<?php

namespace Utopia\Database\Cache;

use Utopia\Cache\Cache;
use Utopia\Cache\Exception\Unavailable;

/**
 * One evictable record holds every writer; its CAS version is the epoch. A cold record
 * gets a fresh identity; even a writer whose registration was evicted rotates
 * that identity after commit, retiring anything filled while it was in flight.
 */
final readonly class Mutation
{
    public function __construct(private Cache $cache)
    {
    }

    public function read(string $key, int $timeout): Epoch
    {
        return $this->change($key, $timeout);
    }

    public function begin(string $key, string $token, int $timeout): void
    {
        $this->change($key, $timeout, $token, true);
    }

    public function finish(string $key, string $token, int $timeout): void
    {
        try {
            $this->change($key, $timeout, $token);
        } catch (\Throwable $error) {
            Unfinished::add($key, $token, $timeout);

            throw $error;
        }
    }

    private function change(string $key, int $timeout, ?string $token = null, bool $begin = false): Epoch
    {
        $unfinished = Unfinished::of($key);
        $record = $key.'#state';
        $optional = null;
        for ($attempt = 0; $attempt < 16; $attempt++) {
            $snapshot = $this->cache->loadVersioned($record);
            $state = $snapshot['value'];
            $changed = $state === false;
            if ($state === false) {
                $state = ['owners' => []];
            }
            if (! \is_array($state) || ! \is_array($state['owners'] ?? null)) {
                throw new Unavailable("Invalid cache mutation record '{$record}'");
            }
            $epoch = $snapshot['version'];
            $owners = [];
            $stored = [];
            $now = \time();
            foreach ($state['owners'] as $owner => $created) {
                if (! \is_string($owner) || ! \is_int($created)) {
                    throw new Unavailable("Invalid cache writer in '{$record}'");
                }
                $stored[$owner] = $created;
                if ($begin || $created + $timeout > $now) {
                    $owners[$owner] = $created;
                } elseif ($token !== null) {
                    $changed = true;
                }
            }
            $held = $owners;
            $releasing = false;
            foreach ($unfinished as $left) {
                if ($left !== $token) {
                    unset($owners[$left], $stored[$left]);
                    $releasing = true;
                }
            }
            if ($token !== null) {
                if ($begin) {
                    $owners[$token] = $now;
                } else {
                    unset($owners[$token]);
                }
                $changed = true;
            }
            if ($releasing && ! $changed) {
                $optional = new Epoch(blockedAt: $held === [] ? $now : \min($held));
                try {
                    $epoch = $this->cache->compareAndSwap($record, ['owners' => $stored], $snapshot['version']);
                } catch (\Throwable) {
                    return $optional;
                }
                if ($epoch === false) {
                    continue;
                }
            } elseif ($changed) {
                $optional = null;
                try {
                    $epoch = $this->cache->compareAndSwap($record, ['owners' => $owners], $snapshot['version']);
                } catch (\Throwable $error) {
                    if (! $releasing) {
                        throw $error;
                    }
                    $unfinished = [];

                    continue;
                }
                if ($epoch === false) {
                    continue;
                }
            }
            Unfinished::forget($key, $unfinished);

            return $owners === []
                ? new Epoch('active:'.$epoch)
                : new Epoch(blockedAt: \min($owners));
        }

        if ($optional !== null) {
            return $optional;
        }

        throw new Unavailable("Cache mutation record kept changing '{$record}'");
    }
}
