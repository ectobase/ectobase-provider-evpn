---
title: "When a host is lost"
description: "What is withdrawn and by whom, how long it takes, and what the old host can still do"
---

# When a host is lost

**There is nothing to do for this provider.** ectobase starts the VMs of the host elsewhere, with the same addresses, once the
controller has cut the old runs off. This page says what happens, how long it can take, and what stays possible on the old
host. [Failure, fencing and recovery](https://ectobase.dev/how-it-works/failure/) has the part of ectobase.

## What happens { #what-happens }

| Step | Who | What |
|---|---|---|
| 1 | the cell | takes the host for lost, and orders a [Fence](https://ectobase.dev/operate/fences/) for each of its Machines |
| 2 | the controller | records that the old run is over, for good, and withdraws its routes at the reflectors |
| 3 | the controller | answers that the run is cut off (`Enforced`), as soon as no connected reflector has the route any more |
| 4 | each other host | deletes its entries for the VM as soon as it learns of it. It sends nothing there any more, and drops what still comes |
| 5 | the cell | starts the VM on another host. The controller announces the same address there |

The lost host is asked for nothing. The controller does not need its address either.

**One VM at a time.** A Fence touches no other VM of the host. A VM that ectobase does not recover, for example because
[most hosts of the cell are lost](https://ectobase.dev/operate/remove-host/#many-hosts-lost-at-once), keeps its network if its
host still runs.

## How long it takes { #how-long }

Normally no time worth mentioning. These make it wait, and it goes on by itself:

| The Fence says | It waits for |
|---|---|
| "no route reflector is connected to take the withdrawals" | a reflector, see [Outages](outages.md#reflectors) |
| "the route reflectors still have the previous leader's route …" | up to 30 seconds after a change of the controller's leader, or about 40 if its node died |
| "a route reflector cannot say yet …" | a reflector that has just started, up to 30 seconds |

```sh
kubectl -n <namespace> describe fence <fence>
```

A Fence of the cell itself is in the cell, so use its kubeconfig.

## What the old host can still do { #old-host }

- **Its own VMs still reach the old one**, if the host runs. They are on one bridge, which nobody else can reach. That ends when
  the host lets go of the interface.
- **A host that has lost its reflectors still hears it**, until it has a session again. The answer in step 3 does not wait for
  such a host.

[Limits](../how-it-works/limits.md#known-gaps) has all such cases.

## When the host comes back { #back }

It needs no cleaning, and takes new VMs at once. It lets go of the VMs that run elsewhere by now, and an old run stays cut off
whatever it does.

The controller blocks nothing that somebody would have to lift. So its entry in the Fence says `Lifted` together with
`Enforced`, also while the host is lost, and a [Fence that stays](https://ectobase.dev/operate/fences/#a-fence-that-stays) never
waits for it. If you [force its end](https://ectobase.dev/operate/fences/#forcing-the-end-of-a-fence), the controller still
withdraws the routes first, and waits for the same things as above.
