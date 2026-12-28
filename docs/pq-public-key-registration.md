# PQ public key registration

A signer can register a post-quantum public key once and use a 21-byte TRON address
(including the network prefix) in later transactions and TVM calls. Full keys remain valid.
Block headers and P2P handshakes still require full keys.

## Activation and fees

| Proposal | Effect | Chain parameter |
| --- | --- | --- |
| `1002` | Enable registration and address references once, with value `1` | `getAllowPqPublicKeyRegistration` |
| `1003` | Set the registration fee to 1 through 100,000,000 SUN after activation | `getPqPublicKeyRegistrationFee` |

The PQ2 fork check must pass before proposing `1002`. Version 42 alone leaves registration
disabled. If the maintenance block H applies the proposal, the new rules apply from H+1.
The separate algorithm switches for FN-DSA-512 and ML-DSA-44 still apply.

## Register and use a key

1. Submit a [PqPublicKeyRegisterContract](../protocol/src/main/protos/core/contract/account_contract.proto)
   with the payer's `owner_address`, the derived `signer_address`, the scheme and the full
   canonical public key. Keys shorter than 100 bytes are ineligible. The payer authorizes
   with Owner permission and pays the registration fee (initially 1,000,000 SUN) plus
   account creation if required. Self-registration requires the key's full-key signature.
   Registration cannot overwrite a binding or grant permissions.
2. Check the signer's `pq_public_key` in a committed GetAccount or GetAccountById response.
   A registration in block B is first usable by address in B+1. A different transaction in B
   cannot use the registered signer in its PQ authorization, even with the full key.
3. In [PQAuthSig](../protocol/src/main/protos/core/Tron.proto), supply either `public_key`
   or `signer_address` alongside the scheme and signature. A missing binding or scheme
   mismatch fails verification. Bandwidth depends on the serialized transaction size.

## TVM inputs

Use the existing precompile addresses and signature encodings. Address lookup adds no
precompile Energy charge. A batch or multi-signature call can mix key sources.

| Address | Full key | Registered signer | Missing or mismatched binding |
| --- | --- | --- | --- |
| `0x02000016` FN-DSA-512 | 32-byte message, 666-byte signature slot, 896-byte key | Replace the key with the address (719 bytes total) | Return zero |
| `0x02000018` ML-DSA-44 | 32-byte message, 2420-byte signature, 1312-byte key | Replace the key with the address (2473 bytes total) | Return zero |
| `0x02000017` and `0x02000019` batch | Full key in `publicKeys[i]` | Use an empty byte string at that index and place the address in the low 21 bytes of `expectedAddresses[i]` | Clear only that result entry |
| `0x0200001a` multi-signature | Full key in `pqPks[i]` | Put the address in `pqPks[i]` and retain `pqSchemes[i]` | Fail the call with empty output |

TVM resolves addresses against the parent of the executing block, even after a registration
earlier in the same block. Constant calls use the selected committed head. Pending registrations
are invisible to TVM. Permission checks use the account state at execution time and count each
signer once across both input formats.
